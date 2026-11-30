package softwareactivation

import (
	"context"
	"slices"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/infra/consolerelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/controllersoftware"
	activation "github.com/AlanD20/groundplane/internal/infra/etcd/softwareactivation"
	preparation "github.com/AlanD20/groundplane/internal/infra/softwarepreparation"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PairedConsoleProtected reports whether the current Healthy native journal's
// paired parent still owns the Console selection. The caller validates the
// installed process, journal and local marker, and verifies durable promotion
// before releasing a stored reservation.
func (service *Service) PairedConsoleProtected(
	ctx context.Context, expected upgrade.Journal, artifact consolerelease.Artifact,
) (bool, error) {
	if err := expected.Validate(); err != nil {
		return false, err
	}
	hasMarker := artifact != (consolerelease.Artifact{})
	if expected.Phase != upgrade.PhaseHealthy || (hasMarker && !artifact.Valid()) {
		return false, errs.New(errs.KindStateConflict, "Console protection requires a qualified native journal")
	}
	snapshot, revision, err := service.queue.ReadTask(ctx, expected.TaskID, 0)
	if err != nil {
		if kind, _ := errs.KindOf(err); kind != errs.KindTaskNotFound || revision <= 0 {
			return false, err
		}
		// The activation owner is collected before the Task itself. A
		// surviving row with an absent parent cannot retire protection.
		_, err := service.records.At(ctx, expected.TaskID, revision)
		if kind, _ := errs.KindOf(err); kind == errs.KindTaskNotFound {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return false, errs.New(errs.KindStateConflict, "Console activation survives its missing parent Task")
	}
	task := snapshot.Task
	if !task.PublicationComplete || task.Actor != workexecution.OperatorActor || task.Scope != (workexecution.Scope{}) {
		return false, errs.New(errs.KindStateConflict, "Console protection has no published platform Task")
	}
	if task.Action == workexecution.ActionUpdate && task.TargetID == controllersoftware.TargetID() {
		if hasMarker || task.ExpectedItems != 1 {
			return false, errs.New(
				errs.KindStateConflict,
				"Standalone Controller Task conflicts with paired Console proof",
			)
		}
		if task.CollectionStartedAt != nil {
			return false, nil
		}
		page, err := service.queue.ListWork(ctx, task.ID, "", 1, revision)
		if err != nil {
			return false, err
		}
		if page.More || len(page.Items) != 1 {
			return false, errs.New(errs.KindStateConflict, "Standalone Controller Task membership differs")
		}
		item := page.Items[0].Item
		if !matchesStandaloneTrial(task, item) {
			return false, errs.New(errs.KindStateConflict, "Standalone Controller Task intent differs")
		}
		_, err = service.matchNativeTrial(ctx, item, revision, expected)
		return false, err
	}
	if task.Action != workexecution.ActionActivate || task.TargetID != activation.TargetID() {
		return false, errs.New(errs.KindStateConflict, "Console protection has no native software activation authority")
	}
	record, err := service.records.At(ctx, task.ID, revision)
	if err != nil {
		if kind, _ := errs.KindOf(err); kind == errs.KindTaskNotFound && task.CollectionStartedAt != nil {
			return false, nil
		}
		return false, err
	}
	captured, graph, err := record.Record.Graph()
	if err != nil {
		return false, err
	}
	if !matchesAcceptedActivationTask(task, captured) || record.Record.ControllerWorkItemID == "" {
		return false, errs.New(errs.KindStateConflict, "Console protection Task differs from its accepted activation")
	}
	input, progress := record.Record.Input, record.Record.Progress
	paired := input.Preparation.Source.Selection == preparation.SelectionAll
	prepared := input.Preparation.Progress.Result
	if progress.StagedController == nil || progress.StagedController.Release != expected.Release ||
		progress.StagedController.Manifest != expected.Manifest || input.PreviousController != expected.PreviousController ||
		!equalTrialAgent(input.Agent, expected.Agent) {
		return false, errs.New(
			errs.KindStateConflict,
			"Console protection journal differs from its captured activation",
		)
	}
	if hasMarker && (!paired || prepared.Console == nil || prepared.Console.Artifact != artifact) {
		return false, errs.New(errs.KindStateConflict, "Console protection marker differs from its captured artifact")
	}
	if paired &&
		(!progress.ConsoleStaged || !progress.AgentStaged || prepared.Console == nil || prepared.Controller == nil ||
			prepared.Controller.APISHA256 != prepared.Console.Artifact.APISHA256) {
		return false, errs.New(errs.KindStateConflict, "Console protection capture does not prove the Controller API")
	}
	if task.FinishedAt != nil {
		if (progress.Phase != activation.PhaseCompleted && progress.Phase != activation.PhaseFailed) ||
			!progress.ControllerApplied || (input.Preparation.Source.Selection.IncludesAgent() && !progress.AgentApplied) {
			return false, errs.New(
				errs.KindStateConflict,
				"Finished Console protection Task lacks its qualified component result",
			)
		}
		if task.CollectionStartedAt != nil {
			return false, nil
		}
	} else if progress.Phase != activation.PhaseStaged {
		return false, errs.New(errs.KindStateConflict, "Unfinished Console protection Task lacks settled staging")
	}
	view, err := service.queue.ReadWork(ctx, task.ID, record.Record.ControllerWorkItemID, revision)
	if err != nil {
		return false, err
	}
	item := view.Item.Item
	index := slices.IndexFunc(graph, func(node workexecution.Item) bool { return node.ID == item.ID })
	if index < 0 || !matchesTrialGraphNode(item, graph[index], task) {
		return false, errs.New(errs.KindStateConflict, "Console protection Controller work differs from its graph")
	}
	capture, err := service.matchNativeTrial(ctx, item, revision, expected)
	if err != nil {
		return false, err
	}
	if capture.PlanID != ids.DeriveAt(ids.KindPlan, record.Record.CreatedAt, item.ID, "controller-activation") {
		return false, errs.New(errs.KindStateConflict, "Console protection Controller input differs from its capture")
	}
	return paired && task.FinishedAt == nil, nil
}

func matchesStandaloneTrial(task workexecution.Task, item workexecution.Item) bool {
	deadline := acceptedaction.ExecutionDeadline(task, item.CreatedAt, upgrade.TaskTimeoutSeconds*time.Second)
	return item.Input != nil && *item.Input == task.Intent && len(item.Dependencies) == 0 &&
		!item.CreatedAt.Before(task.CreatedAt) && item.Deadline.Equal(deadline)
}
