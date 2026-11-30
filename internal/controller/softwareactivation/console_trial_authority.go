package softwareactivation

import (
	"context"
	"slices"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/consolerelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/controllersoftware"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	activation "github.com/AlanD20/groundplane/internal/infra/etcd/softwareactivation"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	preparation "github.com/AlanD20/groundplane/internal/infra/softwarepreparation"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PairedConsoleTrial resolves the Console approved by an in-flight native All
// activation. A negative result requires a proven activation without a Console.
func (service *Service) PairedConsoleTrial(
	ctx context.Context, expected upgrade.Journal,
) (consolerelease.Artifact, bool, error) {
	empty := consolerelease.Artifact{}
	if err := expected.Validate(); err != nil {
		return empty, false, err
	}
	if expected.Phase != upgrade.PhaseStarting && expected.Phase != upgrade.PhaseHealthy {
		return empty, false, errs.New(errs.KindStateConflict, "Controller journal does not qualify a Console trial")
	}
	taskSnapshot, revision, err := service.queue.ReadTask(ctx, expected.TaskID, 0)
	if err != nil {
		return empty, false, err
	}
	task := taskSnapshot.Task
	if !task.PublicationComplete || task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		task.ExpectedItems == 0 || task.ExpectedItems > 3 {
		return empty, false, errs.New(errs.KindStateConflict, "Console trial has no published native Task")
	}
	page, err := service.queue.ListWork(ctx, task.ID, "", 3, revision)
	if err != nil {
		return empty, false, err
	}
	if page.More || len(page.Items) != int(task.ExpectedItems) {
		return empty, false, errs.New(errs.KindStateConflict, "Console trial Task membership is incomplete")
	}
	if task.Action == workexecution.ActionUpdate && task.TargetID == controllersoftware.TargetID() {
		if len(page.Items) != 1 || task.Actor != workexecution.OperatorActor || task.Scope != (workexecution.Scope{}) {
			return empty, false, errs.New(errs.KindStateConflict, "Standalone Controller Task membership differs")
		}
		item := page.Items[0].Item
		if !matchesStandaloneTrial(task, item) {
			return empty, false, errs.New(errs.KindStateConflict, "Standalone Controller Task intent differs")
		}
		_, err := service.matchNativeTrial(ctx, item, revision, expected)
		return empty, false, err
	}
	if task.Action != workexecution.ActionActivate || task.TargetID != activation.TargetID() {
		return empty, false, errs.New(errs.KindStateConflict, "Console trial Task does not activate software")
	}

	record, err := service.records.At(ctx, task.ID, revision)
	if err != nil {
		return empty, false, err
	}
	graphTask, graph, err := record.Record.Graph()
	if err != nil {
		return empty, false, err
	}
	if !matchesAcceptedActivationTask(task, graphTask) || record.Record.ControllerWorkItemID == "" {
		return empty, false, errs.New(errs.KindStateConflict, "Console trial Task differs from its accepted activation")
	}
	items := make(map[workexecution.Operation]workexecution.Item, len(graph))
	for _, node := range graph {
		index := slices.IndexFunc(page.Items, func(snapshot workqueue.ItemSnapshot) bool {
			return snapshot.Item.ID == node.ID
		})
		if index < 0 || !matchesTrialGraphNode(page.Items[index].Item, node, task) {
			return empty, false, errs.New(errs.KindStateConflict, "Console trial work differs from its accepted graph")
		}
		items[node.Operation] = page.Items[index].Item
	}
	stage, err := service.trialStagingReceipt(ctx, record, items[workexecution.SoftwareStaging], revision)
	if err != nil {
		return empty, false, err
	}
	item := items[workexecution.ControllerSoftware]
	capture, err := service.matchNativeTrial(ctx, item, revision, expected)
	if err != nil {
		return empty, false, err
	}
	input := record.Record.Input
	if stage.Controller == nil || capture.PlanID != ids.DeriveAt(
		ids.KindPlan, record.Record.CreatedAt, item.ID, "controller-activation",
	) || capture.Input.Release != stage.Controller.Release || capture.Input.Manifest != stage.Controller.Manifest ||
		capture.Input.PreviousController != input.PreviousController || !equalTrialAgent(capture.Input.Agent, input.Agent) {
		return empty, false, errs.New(
			errs.KindStateConflict,
			"Native Controller trial differs from its staged release and predecessors",
		)
	}
	if input.Preparation.Source.Selection != preparation.SelectionAll {
		return empty, false, nil
	}
	console := items[workexecution.ConsoleSoftware]
	result := input.Preparation.Progress.Result
	waitingForInput := console.Phase == workexecution.Waiting && console.Wait != nil &&
		console.Wait.Reason == workexecution.WaitInput && console.AttemptNumber == 0 &&
		console.Input == nil && !console.ForwardRevoked
	if !waitingForInput {
		reference, err := record.Record.ConsoleReference()
		if err != nil {
			return empty, false, err
		}
		if expected.Phase != upgrade.PhaseHealthy || item.Phase != workexecution.Settled ||
			console.Input == nil || *console.Input != reference {
			return empty, false, errs.New(errs.KindStateConflict, "Console trial does not own the pending Console work")
		}
	}
	if result.Console == nil || result.Controller == nil || result.Controller.APISHA256 == "" ||
		result.Console.Artifact.APISHA256 != result.Controller.APISHA256 {
		return empty, false, errs.New(
			errs.KindStateConflict,
			"Console trial has no matching staged Console and Controller API",
		)
	}
	return result.Console.Artifact, true, nil
}

func matchesAcceptedActivationTask(task, captured workexecution.Task) bool {
	return task.ID == captured.ID && task.Action == captured.Action && task.TargetID == captured.TargetID &&
		task.Scope == captured.Scope && task.Actor == captured.Actor && task.Intent == captured.Intent &&
		task.ExpectedItems == captured.ExpectedItems && !captured.CreatedAt.Before(task.CreatedAt)
}

func matchesTrialGraphNode(item, expected workexecution.Item, task workexecution.Task) bool {
	deadline := expected.Deadline
	if task.Deadline.Before(deadline) {
		deadline = task.Deadline
	}
	return item.Operation == expected.Operation && item.TargetID == expected.TargetID &&
		item.Placement == expected.Placement && item.CreatedAt.Equal(expected.CreatedAt) && item.Deadline.Equal(deadline) &&
		slices.Equal(item.Claims, expected.Claims) && slices.Equal(item.Dependencies, expected.Dependencies)
}

func equalTrialAgent(left, right *upgrade.AgentPredecessor) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

func (service *Service) matchNativeTrial(
	ctx context.Context, item workexecution.Item, revision int64, expected upgrade.Journal,
) (controllersoftware.Capture, error) {
	empty := controllersoftware.Capture{}
	if item.AttemptNumber == 0 {
		return empty, errs.New(errs.KindStateConflict, "Native Controller trial has no admitted work")
	}
	capture, err := service.controllerRecords.Load(ctx, item, revision)
	if err != nil {
		return empty, err
	}
	_, first, err := service.queue.ReadAttempt(ctx, item.TaskID, item.ID, 1, revision)
	if err != nil {
		return empty, err
	}
	attempt := first.Attempt
	if attempt.StartedAt == nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Controller || attempt.Input != *item.Input {
		return empty, errs.New(errs.KindStateConflict, "Native Controller trial has no original execution start")
	}
	origin, err := capture.Record.Journal(attempt.AssignedAt, attempt.Deadline)
	if err != nil {
		return empty, err
	}
	if !origin.SameOperation(expected) {
		return empty, errs.New(errs.KindStateConflict, "Native Controller trial journal differs from its captured work")
	}
	if item.Phase == workexecution.Settled {
		last := first
		if item.AttemptNumber != attempt.Number {
			_, last, err = service.queue.ReadAttempt(ctx, item.TaskID, item.ID, item.AttemptNumber, revision)
			if err != nil {
				return empty, err
			}
		}
		if err := service.verifySettledControllerTrial(ctx, capture, item, last.Attempt, expected); err != nil {
			return empty, err
		}
	} else if err := service.controllerRecords.VerifyRecoveryClaim(ctx, item, revision); err != nil {
		return empty, err
	}
	return capture.Record, nil
}

func (service *Service) verifySettledControllerTrial(
	ctx context.Context, capture keyvalue.Versioned[controllersoftware.Capture], item workexecution.Item,
	attempt workexecution.Attempt, expected upgrade.Journal,
) error {
	if expected.Phase != upgrade.PhaseHealthy || item.Outcome != workexecution.Succeeded || item.Result == nil ||
		attempt.Outcome != workexecution.Succeeded || attempt.FinishedAt == nil || attempt.Result == nil {
		return errs.New(errs.KindStateConflict, "Settled Controller work does not prove healthy qualification")
	}
	saved, found, err := service.controllerRecords.ReadResult(ctx, attempt, capture.ReadRevision)
	if err != nil {
		return err
	}
	journal := saved.Record.Result.Journal
	if !found || journal == nil || journal.Phase != upgrade.PhaseHealthy ||
		!journal.SameOperation(expected) || journal.TrialBootID != expected.TrialBootID {
		return errs.New(errs.KindStateConflict, "Settled Controller receipt differs from the healthy journal")
	}
	_, completion, err := controllersoftware.PrepareResult(capture, saved, attempt)
	if err != nil {
		return err
	}
	accepted := item.Result
	if attempt.Direction == workexecution.Recovery {
		accepted = item.CleanupResult
	}
	if !completion.EffectsSettled || completion.Outcome != workexecution.Succeeded ||
		accepted == nil || completion.Evidence != *accepted || completion.Evidence != *attempt.Result {
		return errs.New(errs.KindStateConflict, "Settled Controller work does not match its qualification receipt")
	}
	return nil
}

func (service *Service) trialStagingReceipt(
	ctx context.Context, record keyvalue.Versioned[activation.Record], item workexecution.Item, revision int64,
) (activation.StagingResult, error) {
	empty := activation.StagingResult{}
	if err := record.Record.MatchStage(item); err != nil {
		return empty, err
	}
	if item.Phase != workexecution.Settled || item.Outcome != workexecution.Succeeded ||
		item.Result == nil || item.AttemptNumber == 0 || record.Record.Progress.Phase != activation.PhaseStaged {
		return empty, errs.New(errs.KindStateConflict, "Console trial has no successful staging proof")
	}
	_, snapshot, err := service.queue.ReadAttempt(ctx, item.TaskID, item.ID, item.AttemptNumber, revision)
	if err != nil {
		return empty, err
	}
	attempt := snapshot.Attempt
	saved, found, err := service.records.StagingResult(ctx, attempt, revision)
	if err != nil {
		return empty, err
	}
	if !found || attempt.FinishedAt == nil || attempt.Outcome != workexecution.Succeeded || attempt.Result == nil {
		return empty, errs.New(errs.KindStateConflict, "Console trial has no accepted staging receipt")
	}
	_, completion, err := activation.PrepareStagingResult(record, saved, attempt)
	if err != nil {
		return empty, err
	}
	result, progress := saved.Record.Result, record.Record.Progress
	if !completion.EffectsSettled || completion.Outcome != workexecution.Succeeded ||
		completion.Evidence != *item.Result || completion.Evidence != *attempt.Result ||
		result.Controller == nil || progress.StagedController == nil || *result.Controller != *progress.StagedController ||
		result.Agent != progress.AgentStaged || (result.Console != nil && *result.Console) != progress.ConsoleStaged {
		return empty, errs.New(errs.KindStateConflict, "Console trial staging receipt differs from its settled outputs")
	}
	return result, nil
}
