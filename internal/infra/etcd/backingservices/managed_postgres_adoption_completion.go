package backingservices

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresAdoptionCompletion struct {
	environmentprojection.BackingManagedPostgresAdoptionRuntime
	EnvoyReadback []byte
}

type ManagedPostgresAdoptionPublication struct {
	Projection    environmentprojection.EnvironmentComposeProjection
	Desired       workqueue.Change
	ProxyArtifact []byte
}

// PublishManagedPostgresAdoptionCompletion seals the first Managed primary
// and stable listener with their desired/applied state and terminal Work. It
// requires authenticated positive readback and all immutable host receipts.
func (repository *Repository) PublishManagedPostgresAdoptionCompletion(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	observed ManagedPostgresAdoptionCompletion,
	compiled ManagedPostgresAdoptionPublication,
	volumeRoot string,
	at time.Time,
) (int64, workexecution.Input, error) {
	change, evidence, err := repository.prepareManagedPostgresAdoptionCompletion(
		ctx,
		queue,
		auth,
		ref,
		observed,
		compiled,
		volumeRoot,
		at,
	)
	if err != nil {
		return 0, workexecution.Input{}, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	if len(change.Mutations) == 0 {
		if err := keyvalue.CheckExactConditions(ctx, repository.store, change.Conditions, 0); err != nil {
			return 0, workexecution.Input{}, err
		}
		for _, guard := range change.Conditions {
			if guard.Key == workqueue.AttemptKey(ref.AttemptID) && guard.ModRevision > observed.RuntimeRevision {
				return guard.ModRevision, evidence, nil
			}
		}
		return 0, workexecution.Input{}, invalidManagedPostgresAdoptionWork()
	}
	budget, err := queue.Measure(ctx, change)
	if err != nil {
		return 0, workexecution.Input{}, err
	}
	compares := len(keyvalue.ImageSelectionConditions(ctx, change.Conditions))
	if max(compares, len(change.Mutations)) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm ||
		budget.Bytes > keyvalue.MaximumBytes {
		return 0, workexecution.Input{}, errs.Newf(errs.KindValidationFailed,
			"Managed PostgreSQL adoption exceeds its atomic storage limit: %d comparisons, %d writes, %d/%d bytes",
			compares, len(change.Mutations), budget.Bytes, keyvalue.MaximumBytes)
	}
	storage, ok := repository.store.(workqueue.DirectPostgresRestoreStore)
	if !ok {
		return 0, workexecution.Input{}, errs.New(
			errs.KindInternal,
			"atomic PostgreSQL adoption settlement storage is unavailable",
		)
	}
	result, err := storage.TransactDirectPostgresRestore(ctx, change.Conditions, change.Mutations)
	if err != nil {
		return 0, workexecution.Input{}, err
	}
	keyvalue.ClearValues(result.FailureReads)
	if !result.Succeeded || result.Revision <= observed.RuntimeRevision {
		return 0, workexecution.Input{}, errs.New(
			errs.KindExecutionWriteContention,
			"Managed PostgreSQL adoption publication changed before commit",
		)
	}
	return result.Revision, evidence, nil
}

func (repository *Repository) prepareManagedPostgresAdoptionCompletion(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	observed ManagedPostgresAdoptionCompletion,
	compiled ManagedPostgresAdoptionPublication,
	volumeRoot string,
	at time.Time,
) (workqueue.Change, workexecution.Input, error) {
	var zero workqueue.Change
	var noEvidence workexecution.Input
	if repository == nil || queue == nil || keyvalue.ValidateContext(ctx) != nil || !recordcodec.IsCanonicalUTC(at) {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	view, err := queue.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, auth.Identity())
	if err != nil {
		return zero, noEvidence, err
	}
	if view.Attempt.Attempt.FinishedAt != nil {
		return repository.replayManagedPostgresAdoptionCompletion(ctx, auth, view, observed)
	}
	basis, err := repository.loadManagedAdoptionFenceBasis(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return zero, noEvidence, err
	}
	defer clear(basis.Reservation.plan.PriorBytes)
	view = basis.View
	task, attempt := view.Work.Task.Task, view.Attempt.Attempt
	if task.Stop != nil || task.CollectionStartedAt != nil || view.Work.Item.Item.ForwardRevoked ||
		view.Checkpoint.Record == nil || !at.Before(attempt.Deadline) {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	effects, evidence, revision, guards, err := repository.readManagedPostgresAdoptionRuntimeCompletion(ctx, basis)
	if err != nil {
		return zero, noEvidence, err
	}
	if observed.RuntimeEvidence != evidence || observed.RuntimeRevision != revision ||
		!basis.matchesManagedAdoptionCompletion(observed, effects, volumeRoot, at) {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	result, err := backingchange.CaptureManagedPostgresInstallationEvidence(
		observed.Topology,
		attempt.Input.ID,
		observed.EnvoyReadback,
	)
	if err != nil {
		return zero, noEvidence, err
	}
	completion, err := queue.ReadCompletionAt(ctx, view)
	if err != nil {
		return zero, noEvidence, err
	}
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		Evidence:       result,
		EffectsSettled: true,
	}
	_, terminal, err := workexecution.Finish(view.Work.Item.Item, attempt, completion.Result, at)
	if err != nil {
		return zero, noEvidence, err
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, noEvidence, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	records, err := repository.prepareManagedPostgresAdoptionRecords(ctx, basis, terminal, observed, compiled)
	if err != nil {
		return zero, noEvidence, err
	}
	defer keyvalue.ClearMutationValues(records.Mutations)
	joined, err := workqueue.JoinChanges(workqueue.Change{Conditions: guards}, settled, records, compiled.Desired)
	if err != nil {
		return zero, noEvidence, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, result, nil
}

func (basis managedAdoptionFenceBasis) matchesManagedAdoptionCompletion(observed ManagedPostgresAdoptionCompletion,
	effects []executionplan.ManagedPostgresAdoptionRuntimeReport, volumeRoot string, at time.Time,
) bool {
	attempt, plan, prior := basis.View.Attempt.Attempt, basis.Reservation.plan, basis.Reservation.prior.Predecessor
	topology, preflight := observed.Topology, plan.Preflight
	runtime, _, err := plan.Runtime(volumeRoot)
	if err != nil || len(effects) != 8 || observed.PublicationEvidence != (workexecution.Input{}) {
		return false
	}
	if _, err := observed.Reference(attempt.Input); err != nil {
		return false
	}
	upstream, primary, proxy := effects[0], effects[6], effects[7]
	head := keyvalue.Condition{
		Key:         blueprints.EnvironmentBlueprintHeadKey(prior.Target.EnvironmentID),
		ModRevision: topology.OwnerHeadRevision,
	}
	return slices.Contains(basis.Guards, head) &&
		observed.FenceRevision == upstream.Action.FenceRevision && observed.FenceEvidence == upstream.Action.FenceEvidence &&
		observed.RuntimeRevision == basis.View.Checkpoint.Revision && observed.RuntimeEvidence == basis.View.Checkpoint.Record.Evidence &&
		upstream.Action.Action == executionplan.ManagedPostgresAdoptionCreateUpstream &&
		primary.Action.Action == executionplan.ManagedPostgresAdoptionEnablePrimaryRestart &&
		proxy.Action.Action == executionplan.ManagedPostgresAdoptionEnableProxyRestart &&
		topology.ServiceID == prior.Target.ServiceID && topology.HostID == attempt.Executor.HostID &&
		topology.RenderGeneration == runtime.RenderGeneration && topology.Primary.ProjectID == prior.Target.ProjectID &&
		topology.Primary.EnvironmentID == prior.Target.EnvironmentID && topology.Primary.ServiceID == runtime.PrimaryServiceID &&
		topology.Primary.ComposeName == runtime.PrimaryName && topology.Primary.ImageID == prior.Target.ImageID &&
		topology.Primary.DataVolumeID == prior.Target.DataVolumeID && topology.Primary.DataVolumeKey == prior.Target.DataVolumeKey &&
		topology.Primary.ContainerID == primary.ObjectID && topology.Primary.StartedAt.Equal(primary.StartedAt) &&
		topology.Primary.RestartPolicy == (backingchange.RestartPolicy{Name: "unless-stopped"}) &&
		topology.PrimaryStorage == preflight.Storage && topology.PrimaryArtifactID == basis.Artifacts.Primary.ID &&
		topology.PrimaryArtifactSHA256 == basis.Artifacts.Primary.SHA256 &&
		topology.Proxy.ServiceID == runtime.ProxyServiceID && topology.Proxy.ComposeName == runtime.ProxyName &&
		topology.Proxy.ImageID == plan.ProxyImageID && topology.Proxy.ContainerID == proxy.ObjectID &&
		topology.Proxy.StartedAt.Equal(proxy.StartedAt) && topology.Primary.ContainerID != prior.Target.ContainerID &&
		topology.Proxy.ContainerID != prior.Target.ContainerID &&
		observed.ProxyArtifact == (workexecution.Input{ID: basis.Artifacts.Proxy.ID, SHA256: basis.Artifacts.Proxy.SHA256}) &&
		observed.StableAlias == preflight.StableAlias && topology.ConsumerNetwork.ID == preflight.ConsumerNetworkID &&
		topology.ConsumerNetwork.DockerID == preflight.ConsumerDockerID && topology.ConsumerIP == preflight.ConsumerIP &&
		topology.ConsumerEndpointID != preflight.ConsumerEndpointID && topology.UpstreamNetwork.ID == plan.UpstreamNetworkID &&
		topology.UpstreamNetwork.DockerID == upstream.ObjectID && topology.UpstreamSubnet == plan.UpstreamSubnet &&
		topology.ProxyUpstreamIP == plan.ProxyUpstreamIP && topology.SpareIP == plan.SpareIP && topology.Route == runtime.Route &&
		observed.Primary.SystemID == preflight.Primary.SystemID && observed.Primary.ServerVersion == preflight.Primary.ServerVersion &&
		!topology.ObservedAt.Before(
			proxy.ObservedAt,
		) && !topology.ObservedAt.After(at) && at.Sub(topology.ObservedAt) <= 30*time.Second
}
