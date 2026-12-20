package backupruntime

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type ManagedPostgresCandidateRecovery struct {
	Effect        backingchange.Effect
	GrantRevision int64
	Recovery      executionplan.PostgresRecoveryObservation
	Shutdown      executionplan.PostgresShutdownObservation
	logical       *pginstancebackup.LogicalRestoreCandidateRequest
}

// RecoverManagedPostgresCandidate completes only archive recovery and durable
// clean shutdown of the confined PostgreSQL helper. Storage remains staged.
func RecoverManagedPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	volumeRoot string,
	dependencies PostgresInstanceCandidateDependencies,
) (ManagedPostgresCandidateRecovery, error) {
	var zero ManagedPostgresCandidateRecovery
	if ctx == nil {
		return zero, invalidPostgresInstanceCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, started.Executor)
	if err != nil {
		return zero, err
	}
	if bound.Plan.Mode != backingchange.Managed || bound.ManagedEndpoint == nil ||
		len(bound.Cutover.Receipts) != 0 ||
		(bound.Cutover.Pending != nil && (*bound.Cutover.Pending != effect || bound.PendingGrantRevision != revision)) {
		return zero, invalidPostgresInstanceCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	if bound.Plan.Operation == backingchange.ReplaceWithDatabase {
		return recoverManagedPostgresLogicalCandidate(
			ctx,
			bound,
			assignment,
			started,
			effect,
			revision,
			volumeRoot,
			dependencies,
		)
	}
	result, stopped, err := restorePostgresInstanceCandidateForHandoff(
		ctx,
		bound,
		assignment,
		started,
		effect,
		revision,
		volumeRoot,
		dependencies,
	)
	if err != nil {
		return zero, err
	}
	return managedPostgresCandidateRecovery(result, stopped, effect, revision)
}

func managedPostgresCandidateRecovery(
	result postgresInstanceCandidateResult,
	stopped pginstancebackup.RestoreCandidateShutdown,
	effect backingchange.Effect,
	revision int64,
) (ManagedPostgresCandidateRecovery, error) {
	recovered, err := result.recoveryObservation()
	if err != nil {
		return ManagedPostgresCandidateRecovery{}, err
	}
	return ManagedPostgresCandidateRecovery{
		Effect: effect, GrantRevision: revision, Recovery: recovered,
		Shutdown: executionplan.PostgresShutdownObservation{
			ContainerID:   recovered.ContainerID,
			StartedAt:     recovered.StartedAt,
			FinishedAt:    stopped.FinishedAt,
			ControlSHA256: stopped.ControlSHA256,
		},
	}, nil
}

// AdoptManagedPostgresCandidate performs the inode-preserving handoff under the
// retained clean shutdown checkpoint. The prior key comes from the same
// reviewed installation as the prior Volume ID.
func AdoptManagedPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	recovered ManagedPostgresCandidateRecovery,
	transfer backingchange.ManagedPostgresDormantAdmission,
	volumeRoot string,
	dependencies PostgresInstanceCandidateDependencies,
) (pginstancebackup.RestoreCandidateTransfer, error) {
	var zero pginstancebackup.RestoreCandidateTransfer
	if ctx == nil || started.StartedAt == nil || dependencies.Lookup == nil {
		return zero, invalidPostgresInstanceCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, started.Executor)
	if err != nil {
		return zero, err
	}
	target, err := managedPostgresCandidateTransferTarget(bound, volumeRoot)
	if err != nil {
		return zero, err
	}
	if len(bound.Cutover.Receipts) != 0 || !workexecution.SameAssignment(bound.Attempt, started) ||
		transfer.Effect != recovered.Effect || transfer.AuthorityInput != bound.ManagedEndpointInput || transfer.Absent || transfer.Revision != 0 ||
		transfer.GrantRevision != recovered.GrantRevision || transfer.RecoveryRevision <= transfer.GrantRevision ||
		transfer.ShutdownRevision <= transfer.RecoveryRevision || transfer.TransferRevision <= transfer.ShutdownRevision ||
		(bound.Cutover.Pending != nil && (*bound.Cutover.Pending != recovered.Effect || bound.PendingGrantRevision != recovered.GrantRevision)) {
		return zero, invalidPostgresInstanceCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	if bound.Plan.Operation == backingchange.ReplaceWithDatabase {
		if recovered.logical == nil {
			return zero, invalidPostgresInstanceCandidate()
		}
		return TransferPostgresLogicalCandidateStorage(ctx, bound, *recovered.logical, volumeRoot, dependencies)
	}
	result, stopped, err := readManagedPostgresStoppedPhysicalCandidate(
		ctx,
		assignment,
		bound,
		started,
		recovered,
		volumeRoot,
		dependencies,
	)
	if err != nil {
		return zero, err
	}
	return transferPostgresCandidateStorage(ctx, result, stopped, target, dependencies, transfer.Replay)
}

func readManagedPostgresStoppedPhysicalCandidate(ctx context.Context, assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange, started workexecution.Attempt, recovered ManagedPostgresCandidateRecovery,
	volumeRoot string, dependencies PostgresInstanceCandidateDependencies,
) (postgresInstanceCandidateResult, pginstancebackup.RestoreCandidateShutdown, error) {
	var noCandidate postgresInstanceCandidateResult
	var noShutdown pginstancebackup.RestoreCandidateShutdown
	// Adoption must reopen the committed transcript. It cannot launch another
	// helper or download another archive if the transcript is incomplete.
	if dependencies.Lookup == nil || dependencies.LookupRecovery == nil || dependencies.LookupShutdown == nil ||
		dependencies.LookupAccess == nil {
		return noCandidate, noShutdown, invalidPostgresInstanceCandidate()
	}
	artifact, err := openInstanceRestoreArchiveAuthority(bound.Plan, assignment.GetRestoreArtifact())
	if err != nil {
		return noCandidate, noShutdown, err
	}
	selection, ok := artifact.InstanceSelection()
	if !ok {
		return noCandidate, noShutdown, invalidPostgresInstanceCandidate()
	}
	grant := postgresInstanceCandidateGrant{
		Plan:                 bound.Plan,
		Effect:               recovered.Effect,
		GrantRevision:        recovered.GrantRevision,
		Executor:             started.Executor,
		Attempt:              started,
		VolumeRoot:           volumeRoot,
		RuntimeInput:         assignment.GetRuntimeInput(),
		ManagedEndpoint:      bound.ManagedEndpoint,
		ManagedEndpointInput: bound.ManagedEndpointInput,
	}
	if err := validatePostgresInstanceCandidateGrant(grant, time.Now()); err != nil {
		return noCandidate, noShutdown, err
	}
	binding, request, err := openPostgresInstanceCandidateRuntime(
		grant,
		bound.Plan.RecoveryPoint,
		selection.Archive.GetCatalogInventorySha256(),
	)
	if err != nil {
		return noCandidate, noShutdown, err
	}
	wireLaunch, err := dependencies.Lookup(ctx)
	if err != nil {
		return noCandidate, noShutdown, err
	}
	launch, err := openPostgresInstanceCandidateLaunch(wireLaunch, binding, request)
	if err != nil {
		return noCandidate, noShutdown, err
	}
	wireRecovery, err := dependencies.LookupRecovery(ctx)
	if err != nil {
		return noCandidate, noShutdown, err
	}
	result, err := restoreRecordedPostgresRecovery(request, launch, wireRecovery)
	if err != nil {
		return noCandidate, noShutdown, err
	}
	observed, err := result.recoveryObservation()
	if err != nil || observed != recovered.Recovery {
		return noCandidate, noShutdown, invalidPostgresInstanceCandidate()
	}
	credentials, err := dependencies.LookupAccess(ctx, observed)
	if err != nil {
		return noCandidate, noShutdown, err
	}
	if credentials == nil || dependencies.Postgres == nil || dependencies.Stages == nil {
		return noCandidate, noShutdown, invalidPostgresInstanceCandidate()
	}
	wireShutdown, err := dependencies.LookupShutdown(ctx)
	if err != nil {
		return noCandidate, noShutdown, err
	}
	stopped, err := restoreRecordedPostgresShutdown(
		result.Runtime,
		observed,
		wireShutdown,
		started.Deadline,
		time.Now(),
	)
	if err != nil {
		return noCandidate, noShutdown, err
	}
	actual, err := managedPostgresCandidateRecovery(result, stopped, recovered.Effect, recovered.GrantRevision)
	if err != nil || actual != recovered {
		return noCandidate, noShutdown, invalidPostgresInstanceCandidate()
	}
	return result, stopped, nil
}

func managedPostgresCandidateTransferTarget(
	bound executionplan.BoundBackingChange,
	root string,
) (pginstancebackup.RestoreCandidateVolumeTarget, error) {
	var zero pginstancebackup.RestoreCandidateVolumeTarget
	plan, authority := bound.Plan, bound.ManagedEndpoint
	if plan.Mode != backingchange.Managed || authority == nil ||
		(plan.PriorRuntime != nil) != (bound.ManagedPredecessor != nil) ||
		(plan.PriorAbsence != nil) != (bound.ManagedPredecessorAbsence != nil) {
		return zero, invalidPostgresInstanceCandidate()
	}
	reference, err := authority.Reference(plan)
	if err != nil || reference != bound.ManagedEndpointInput || authority.HostID != bound.Attempt.Executor.HostID {
		return zero, invalidPostgresInstanceCandidate()
	}
	dir, err := environmentpath.Derive(root, environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
		ProjectID: plan.BackingProject, EnvironmentID: plan.Environment})
	artifact := bound.Runtime.GetCompose()
	volumes := artifact.GetVolumes()
	key := "db-" + strings.ToLower(plan.CandidateVolume)
	data := slices.IndexFunc(volumes, func(volume *agentpb.ComposeVolume) bool {
		return volume.GetVolumeId() == plan.CandidateVolume && volume.GetComposeName() == key
	})
	if err != nil || dir != artifact.GetAuthorizedVolumeDir() || data < 0 ||
		len(artifact.GetServices()) != 1 || plan.CandidateVolume == plan.PriorVolume {
		return zero, invalidPostgresInstanceCandidate()
	}
	if len(volumes) != 1 {
		if _, err := executionplan.BackingPostgresAdditionalVolumes(artifact, artifact.GetServices()[0], plan.CandidateVolume); err != nil {
			return zero, err
		}
	}
	return pginstancebackup.RestoreCandidateVolumeTarget{VolumeRoot: root, BackingServiceID: plan.BackingProject,
		EnvironmentID: plan.Environment, AuthorizedVolumeDir: dir, CandidateVolumeID: plan.CandidateVolume, CandidateComposeKey: key,
		PriorVolumeID: plan.PriorVolume, PriorComposeKey: authority.OriginalVolumeKey}, nil
}
