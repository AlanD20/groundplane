package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// prepareManagedPostgresPrivateStageDormant records the candidate before its
// isolated helper can be retired. It consumes no cutover receipt.
func (repository *Repository) prepareManagedPostgresPrivateStageDormant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	request *agentpb.BackingChangeLaunchRequest,
	observed *executionplan.DormantBackingCandidate,
	at time.Time,
) (PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate], error) {
	var zero PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate]
	plan := loaded.state.Plan
	if !requiresManagedPostgresPrivateStageRetirement(plan) ||
		len(loaded.state.Cutover.Receipts) != 0 ||
		!request.GetLookup() ||
		executionplan.ValidateBackingChangeLaunch(request, loaded.view.Attempt.Attempt,
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_UNSPECIFIED) != nil {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	placement, err := repository.PrepareManagedPostgresDormantCandidateDispatch(
		ctx,
		ref,
		revision,
		request.GetGrantRevision(),
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if placement.Absent || placement.ReplayRevision <= placement.ShutdownRevision ||
		placement.transferRevision <= placement.ShutdownRevision ||
		len(placement.Change.Mutations) != 0 {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	inputs, _, err := repository.readManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		placement.Authority,
		placement.AuthorityInput,
		ref.Executor.HostID,
		inputs.Runtime,
	)
	if err != nil {
		return zero, err
	}
	prior, err := executionplan.OpenManagedPostgresRestorePrior(inputs.PriorRuntime, inputs.PriorAbsence, plan,
		placement.Authority, runtime.GetCompose().GetAuthorizedVolumeDir())
	if err != nil {
		return zero, err
	}
	recoveryKey := CandidateLaunchKey(ref.WorkID) + "/postgres-recovery"
	values, err := repository.readExact(ctx, revision, recoveryKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	recovered, err := readCandidateCheckpoint[executionplan.PostgresRecoveryObservation](
		values[0],
		recoveryKey,
		request.GetGrantRevision(),
		revision,
	)
	if err != nil || values[0].ModRevision != placement.RecoveryRevision ||
		(recovered.LogicalRestoreToolVersion != "") != (plan.Operation == change.ReplaceWithDatabase) {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	validate := func(candidate executionplan.DormantBackingCandidate) error {
		if candidate.ContainerID == prior.Topology.Primary.ContainerID ||
			candidate.ContainerID == placement.Authority.Proxy.ContainerID ||
			placement.Preflight.Storage == prior.Topology.PrimaryStorage ||
			candidate.DataDevice != placement.Preflight.Storage.Device ||
			candidate.DataInode != placement.Preflight.Storage.Inode {
			return invalidManagedPostgresCandidateVerification()
		}
		_, err := executionplan.ValidateDormantPostgresCandidate(candidate, plan, runtime, recovered)
		return err
	}
	return prepareCandidateCheckpoint(
		ctx,
		repository,
		placement.Change,
		postgresDormantKey(ref.WorkID),
		revision,
		placement.ReplayRevision,
		observed,
		validate,
	)
}

func requiresManagedPostgresPrivateStageRetirement(plan change.Plan) bool {
	return plan.Mode == change.Managed && (plan.Operation == change.ReplaceWithDatabase ||
		plan.Operation == change.RestoreInstance && plan.PriorAbsence != nil)
}

func (repository *Repository) requireManagedPostgresLogicalDormant(
	ctx context.Context,
	workID string,
	revision, placementRevision int64,
	expected executionplan.DormantBackingCandidate,
) (workqueue.Change, error) {
	key := postgresDormantKey(workID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	observed, err := readCandidateCheckpoint[executionplan.DormantBackingCandidate](
		values[0],
		key,
		placementRevision,
		revision,
	)
	if err != nil || observed != expected {
		return workqueue.Change{}, invalidManagedPostgresCandidateVerification()
	}
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: values[0].ModRevision}}}, nil
}
