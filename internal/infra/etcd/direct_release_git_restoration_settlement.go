package etcd

import (
	"bytes"
	"context"
	"encoding/hex"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// SettleCompletedGitReleaseRestoration joins typed Git ancestry, verified
// native recovery effects and the exact predecessor state before closing Work.
// A coordinator still owns parent outcome and release of ingress holds.
func (ledger *ReleaseLedger) SettleCompletedGitReleaseRestoration(ctx context.Context, view workqueue.ResumeView,
	input releaseexecution.RecoveryInput, authorization []keyvalue.Condition, at time.Time,
) error {
	if !view.CurrentExecutor {
		return invalidGitReleaseRestoration("Git restoration completion requires its current Agent")
	}
	return ledger.settleProvenGitReleaseRestoration(ctx, view, input, authorization, at)
}

// SettleInterruptedGitReleaseRestoration accounts for fully recorded effects
// under replacement authentication. The replacement gains no effect grant.
func (ledger *ReleaseLedger) SettleInterruptedGitReleaseRestoration(ctx context.Context, view workqueue.ResumeView,
	input releaseexecution.RecoveryInput, authorization agentregistration.WorkAuthorization, at time.Time,
) error {
	identity, original := authorization.Identity(), view.Attempt.Attempt.Executor
	if ledger == nil || ledger.store == nil || view.CurrentExecutor || view.ExecutorRevision <= 0 ||
		identity.HostID != original.HostID || identity.Generation <= original.Generation {
		return invalidGitReleaseRestoration(
			"Git restoration reconciliation requires a replacement Agent on the same Host",
		)
	}
	receipt, err := authorization.ForReceipt(original)
	if err != nil {
		return err
	}
	guards, err := receipt.Conditions()
	if err != nil {
		return err
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return err
	}
	current, err := queue.ReadExecutor(ctx, view.Work.Item.Item.Placement)
	if err != nil {
		return err
	}
	if current.Revision != view.ExecutorRevision || current.Record.Identity != identity {
		return invalidGitReleaseRestoration("Git restoration replacement Agent changed before reconciliation")
	}
	attempt := view.Attempt.Attempt
	proven, err := receipt.ReadResult(ctx, queue, attempt.TaskID, attempt.WorkItemID, attempt.ID)
	if err != nil {
		return err
	}
	if proven.ExecutorRevision != current.Revision || proven.Work.Task.Revision != view.Work.Task.Revision ||
		proven.Work.Item.Revision != view.Work.Item.Revision || proven.Attempt.Revision != view.Attempt.Revision ||
		proven.Checkpoint.Revision != view.Checkpoint.Revision {
		return errs.New(errs.KindExecutionWriteContention, "Git restoration changed during replacement reconciliation")
	}
	return ledger.settleProvenGitReleaseRestoration(ctx, proven, input, guards, at)
}

func (ledger *ReleaseLedger) settleProvenGitReleaseRestoration(ctx context.Context, view workqueue.ResumeView,
	input releaseexecution.RecoveryInput, authorization []keyvalue.Condition, at time.Time,
) error {
	if ledger == nil || ledger.store == nil || len(authorization) == 0 || !view.ActiveAttempt ||
		!view.CanSettleResult() || view.Attempt.Attempt.StartedAt == nil ||
		input.Git == nil || input.Validate() != nil || input.PreservesServing() ||
		!workexecution.SameAssignment(input.Input.Attempt, view.Attempt.Attempt) {
		return invalidGitReleaseRestoration("Git restoration completion requires the current captured Agent attempt")
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return err
	}
	task, revision := view.Work.Task.Task, view.Work.ReadRevision
	edge, err := queue.ReadWork(ctx, task.ID, workexecution.GitRefreshEdgeWorkID(task), revision)
	if err != nil {
		return err
	}
	if edge.Task.Revision != view.Work.Task.Revision || edge.ReadRevision != revision {
		return invalidGitReleaseRestoration("Git restoration and edge Work were read at different Task revisions")
	}
	sources, err := ledger.LoadGitReleaseRestorationSources(ctx, edge)
	if err != nil {
		return err
	}
	defer sources.Clear()
	if err := MatchGitReleaseRestorationWork(task, view.Work.Item.Item, sources.Release.Input.Configuration.Placement); err != nil {
		return err
	}
	if err := verifyGitReleaseRestorationInput(view, input, sources); err != nil {
		return err
	}
	inputGuard, err := ledger.GitReleaseRestorationInputCondition(ctx, view.Work, sources)
	if err != nil {
		return err
	}
	proof, err := releasework.LoadRecoveryCompletionProof(ctx, ledger.store, view, input)
	if err != nil {
		return err
	}
	if at.IsZero() || at.Location() != time.UTC || at.Before(proof.Progress.Record.Report.Progress.UpdatedAt) {
		return invalidGitReleaseRestoration("Git restoration completion precedes its verified effects")
	}
	hooks, err := ledger.prepareGitRestorationHooks(ctx, queue, view, input, sources, proof, at)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(hooks.Mutations)
	resources, err := ledger.prepareGitRestoredResources(ctx, view, sources, at)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(resources.Mutations)
	completion, err := queue.ReadCompletionAt(ctx, view)
	if err != nil {
		return err
	}
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome: workexecution.Succeeded, Evidence: view.Checkpoint.Record.Evidence, EffectsSettled: true,
	}
	execution, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(execution.Mutations)
	conditions := workqueue.Change{Conditions: []keyvalue.Condition{inputGuard}}
	result, err := queue.Commit(ctx, workqueue.Change{Conditions: authorization},
		workqueue.Change{Conditions: sources.Conditions}, workqueue.Change{Conditions: proof.Conditions},
		conditions, hooks, resources, execution,
	)
	keyvalue.ClearValues(result.FailureReads)
	if err == nil && !result.Succeeded {
		return errs.New(errs.KindExecutionWriteContention, "Git restoration authority changed before atomic completion")
	}
	return err
}

func verifyGitReleaseRestorationInput(view workqueue.ResumeView, input releaseexecution.RecoveryInput,
	sources GitReleaseRestorationSources,
) error {
	task, cause := view.Work.Task.Task, input.Git
	authority, err := GitReleaseRestorationAuthority(task, sources)
	if err != nil {
		return err
	}
	if !releaseexecution.EqualGitRestoration(cause, authority) ||
		!sameGitRestorationTerminalAttempt(input.Forward, sources.Source.Attempt) {
		return invalidGitReleaseRestoration("Git restoration differs from its captured forward Release and failed edge")
	}
	release, captured := input.Input.Release, sources.Release
	if release.GetServiceId() != captured.Intent.ServiceID ||
		release.GetEnvironmentId() != captured.Intent.EnvironmentID ||
		release.GetOperationId() != captured.Intent.OperationID ||
		release.GetReleaseId() != captured.Intent.ID ||
		release.GetRenderGeneration() != captured.Rollout.Record.Render.Projection.RenderGeneration ||
		len(captured.Predecessors) != 1 ||
		captured.Rollout.Record.Render.Strategy != domain.StrategyRecreate ||
		release.GetStrategy() != agentpb.WorkReleaseStrategy_WORK_RELEASE_STRATEGY_RECREATE ||
		!slices.Equal(release.GetConfigurationDestinations(), captured.Input.Configuration.Destinations) ||
		!matchesGitRestorationHooks(release.GetHooks(), captured) ||
		!matchesGitRestorationConfiguration(release.GetConfiguration(), &captured.Input.Configuration.Current) ||
		!matchesGitRestorationConfiguration(release.GetPriorConfiguration(), sources.PriorConfiguration) {
		return invalidGitReleaseRestoration("Git restoration machine input differs from the sealed Release")
	}
	predecessor := captured.Predecessors[0]
	prior := release.GetPredecessor()
	if predecessor.Serving == nil || prior == nil || prior.Absent ||
		prior.ReleaseId != predecessor.Serving.ServingReleaseID || prior.Target != string(predecessor.Serving.Target) ||
		!bytes.Equal(prior.CurrentArtifact, predecessor.CurrentArtifact) ||
		!bytes.Equal(prior.RetainedArtifact, predecessor.RetainedPriorArtifact) {
		return invalidGitReleaseRestoration("Git restoration predecessor differs from the sealed native runtime")
	}
	candidate, err := releaserender.OpenReleaseCandidateArtifact(captured.Rollout.Record)
	if err != nil {
		return err
	}
	if !proto.Equal(candidate, release.GetCandidate()) {
		return invalidGitReleaseRestoration("Git restoration candidate differs from the sealed native Release")
	}
	return nil
}

func sameGitRestorationTerminalAttempt(actual, expected workexecution.Attempt) bool {
	return workexecution.SameAssignment(actual, expected) && actual.Outcome == expected.Outcome &&
		actual.StartedAt != nil && expected.StartedAt != nil && actual.StartedAt.Equal(*expected.StartedAt) &&
		actual.FinishedAt != nil && expected.FinishedAt != nil && actual.FinishedAt.Equal(*expected.FinishedAt) &&
		actual.Result != nil && expected.Result != nil && *actual.Result == *expected.Result
}

func matchesGitRestorationHooks(hooks []*agentpb.ReleaseWorkHook, capture ReleaseWorkSources) bool {
	expected := capture.Rollout.Record.Render.Hooks
	if len(hooks) != len(expected) {
		return false
	}
	for index, hook := range hooks {
		source := expected[index]
		if hook == nil || hook.GetExecutionId() != source.ScriptExecutionID || hook.GetScriptId() != source.ScriptID ||
			hook.GetPhase() != string(source.When) || hook.GetOrder() != uint32(source.Order) ||
			hook.GetInput().GetInputId() != source.Input.ID ||
			hex.EncodeToString(hook.GetInput().GetSha256()) != source.Input.SHA256 {
			return false
		}
	}
	return true
}

func matchesGitRestorationConfiguration(
	wire *agentpb.WorkConfigurationReference,
	ref *runtimeconfiguration.Reference,
) bool {
	if ref == nil {
		return wire == nil
	}
	return wire != nil && wire.ConfigurationId == ref.ID && wire.EnvironmentId == ref.EnvironmentID &&
		wire.Generation == ref.Generation && hex.EncodeToString(wire.Sha256) == ref.SHA256
}

func (ledger *ReleaseLedger) prepareGitRestorationHooks(ctx context.Context, queue *workqueue.Repository,
	view workqueue.ResumeView, input releaseexecution.RecoveryInput, sources GitReleaseRestorationSources,
	proof releasework.RecoveryCompletionProof, at time.Time,
) (workqueue.Change, error) {
	source, err := queue.ReadWork(ctx, input.Forward.TaskID, input.Forward.WorkItemID, view.Work.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if source.Item.Revision != sources.Source.Revision || source.Task.Revision != view.Work.Task.Revision ||
		source.ReadRevision != view.Work.ReadRevision || proof.Progress.Record == nil ||
		proof.Progress.Record.Proofs[0] == nil {
		return workqueue.Change{}, invalidGitReleaseRestoration(
			"Git restoration hook proof differs from its retained source Work",
		)
	}
	scripts, err := NewScriptRepository(ledger.store)
	if err != nil {
		return workqueue.Change{}, err
	}
	return scripts.PrepareReleaseHookRecovery(ctx, source, input,
		proof.Evidence[0].Result.Quiescence, *proof.Progress.Record.Proofs[0], at)
}
