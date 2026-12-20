package agent

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupconfiguration"
	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const managedPostgresDormancyKind = "backing_change_managed_postgres_dormant"

// PlaceManagedPostgresDormantCandidate installs only the exact stopped
// candidate. It returns evidence for native verification, without authorizing
// a database start, predecessor fence, or routing change.
func (exchange *nativeExchange) PlaceManagedPostgresDormantCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	recovered backupruntime.ManagedPostgresCandidateRecovery,
	volumeRoot string,
	staging *backupruntime.Staging,
	taskRunner runner.Runner,
	compose *composehelpercontainer.Executor,
	materializer backupconfiguration.ConfigFileMaterializer,
) (executionplan.DormantBackingCandidate, backingchange.ManagedPostgresDormantAdmission, error) {
	var zero executionplan.DormantBackingCandidate
	var noAdmission backingchange.ManagedPostgresDormantAdmission
	if ctx == nil || started.Validate() != nil || started.StartedAt == nil || started.FinishedAt != nil ||
		taskRunner == nil || staging == nil || compose == nil {
		return zero, noAdmission, invalidManagedPostgresRecovery()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, noAdmission, err
	}
	if bound.Plan.Mode != backingchange.Managed || bound.ManagedEndpoint == nil ||
		bound.ManagedPostgresPriorTopology() == nil ||
		!workexecution.SameAssignment(bound.Attempt, started) ||
		len(bound.Cutover.Receipts) != 0 ||
		recovered.GrantRevision <= 0 ||
		executionplan.ValidatePostgresShutdownObservation(
			recovered.Shutdown,
			recovered.Recovery,
			started.Deadline,
			time.Now(),
		) != nil {
		return zero, noAdmission, invalidManagedPostgresRecovery()
	}
	progress := bound.Cutover
	if progress.Pending == nil {
		progress, err = progress.Begin(bound.Plan)
		if err != nil {
			return zero, noAdmission, err
		}
	}
	if *progress.Pending != recovered.Effect || recovered.Effect.Step != backingchange.VerifyCandidate ||
		(bound.PendingGrantRevision != 0 && bound.PendingGrantRevision != recovered.GrantRevision) {
		return zero, noAdmission, invalidManagedPostgresRecovery()
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	storage := backingchange.PostgresStorageIdentity{
		Device: recovered.Recovery.PayloadDevice,
		Inode:  recovered.Recovery.DataInode,
	}
	original := bound.ManagedPostgresPriorTopology()
	if !storage.Valid() || storage == original.PrimaryStorage {
		return zero, noAdmission, invalidManagedPostgresRecovery()
	}
	if bound.ManagedPredecessorAbsence == nil {
		retained, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, original.Primary)
		if err != nil {
			return zero, noAdmission, err
		}
		if retained.Device != original.PrimaryStorage.Device || retained.Inode != original.PrimaryStorage.Inode {
			return zero, noAdmission, invalidManagedPostgresRecovery()
		}
	}
	admission, err := exchange.requestManagedPostgresDormancy(ctx, started, recovered, bound.ManagedEndpointInput, nil)
	if err != nil {
		return zero, noAdmission, err
	}
	adopted := pginstancebackup.RestoreCandidateTransfer{VolumeID: bound.Plan.CandidateVolume,
		DockerVolume: "gp_vol_" + strings.ToLower(
			bound.Plan.CandidateVolume,
		), DataDevice: storage.Device, DataInode: storage.Inode}
	if admission.Absent {
		if err := exchange.materializeManagedPostgresCandidateConfiguration(ctx, assignment.GetRuntimeInput(), bound, started, volumeRoot, materializer); err != nil {
			return zero, noAdmission, err
		}
		admission, err = exchange.admitManagedPostgresDormancy(
			ctx,
			assignment,
			started,
			bound,
			progress,
			recovered,
			volumeRoot,
			staging,
			taskRunner,
			admission,
			adopted,
		)
		if err != nil {
			return zero, noAdmission, err
		}
	} else if err := composehelper.VerifyManagedPostgresRestoreConfiguration(bound.Plan, *bound.ManagedEndpoint, bound.ManagedEndpointInput,
		started.Executor.HostID, volumeRoot, assignment.GetRuntimeInput()); err != nil {
		return zero, noAdmission, err
	}
	if admission.Absent || admission.Preflight.Storage != storage ||
		backingchange.ValidateManagedPostgresCandidateAddress(
			bound.Plan,
			*bound.ManagedEndpoint,
			admission.Preflight.Address,
		) != nil {
		return zero, noAdmission, invalidManagedPostgresRecovery()
	}
	dormant, err := compose.ExecuteManagedPostgresRestoreDormancy(
		ctx,
		volumeRoot,
		started.Executor,
		assignment,
		adopted,
		admission,
	)
	if err != nil {
		return zero, noAdmission, err
	}
	if bound.Plan.Operation == backingchange.ReplaceWithDatabase || bound.ManagedPredecessorAbsence != nil {
		if err := exchange.retireManagedPostgresPrivateStage(ctx, assignment, bound, started, recovered, admission, dormant,
			volumeRoot, staging, compose); err != nil {
			return zero, noAdmission, err
		}
	}
	return dormant, admission, nil
}

func (exchange *nativeExchange) retireManagedPostgresPrivateStage(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	recovered backupruntime.ManagedPostgresCandidateRecovery,
	admission backingchange.ManagedPostgresDormantAdmission,
	dormant executionplan.DormantBackingCandidate,
	volumeRoot string,
	staging *backupruntime.Staging,
	compose *composehelpercontainer.Executor,
) error {
	if _, err := executionplan.ValidateDormantPostgresCandidate(dormant, bound.Plan, bound.Runtime, recovered.Recovery); err != nil {
		return err
	}
	wire := executionplan.EncodeDormantBackingCandidate(dormant)
	if err := exchange.RecordBackingChangePostgresDormant(ctx, started, recovered.Effect, recovered.GrantRevision, wire); err != nil {
		return err
	}
	return exchange.withPostgresCandidateSource(
		ctx,
		assignment,
		bound,
		started,
		recovered.Effect,
		recovered.GrantRevision,
		staging,
		func(engine backupruntime.PostgresInstanceCandidateDependencies, requireSourceReleased func() error) error {
			if err := requireSourceReleased(); err != nil {
				return err
			}
			requireDormant := func(ctx context.Context, expected pginstancebackup.RestoreCandidateTransfer) error {
				if err := requireSourceReleased(); err != nil {
					return err
				}
				stored, err := exchange.LookupBackingChangePostgresDormant(
					ctx,
					started,
					recovered.Effect,
					recovered.GrantRevision,
				)
				if err != nil {
					return err
				}
				recorded, err := executionplan.DecodeDormantBackingCandidate(stored)
				if err != nil || recorded != dormant || recorded.DataVolumeID != expected.VolumeID ||
					recorded.DataDockerName != expected.DockerVolume ||
					recorded.DataDevice != expected.DataDevice ||
					recorded.DataInode != expected.DataInode {
					return invalidManagedPostgresRecovery()
				}
				// The replay can only inspect the admitted dormant workload.
				replay := admission
				replay.Replay = true
				actual, err := compose.ExecuteManagedPostgresRestoreDormancy(
					ctx,
					volumeRoot,
					started.Executor,
					assignment,
					expected,
					replay,
				)
				if err != nil {
					return err
				}
				if actual != recorded {
					return invalidManagedPostgresRecovery()
				}
				return nil
			}
			if bound.Plan.Operation == backingchange.ReplaceWithDatabase {
				return backupruntime.RetireManagedPostgresLogicalCandidateStage(
					ctx,
					bound,
					recovered,
					volumeRoot,
					engine,
					requireDormant,
				)
			}
			return backupruntime.RetireManagedPostgresMissingPrimaryStage(
				ctx, assignment, bound, started, recovered, volumeRoot, engine, requireDormant)
		},
	)
}

func (exchange *nativeExchange) admitManagedPostgresDormancy(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	bound executionplan.BoundBackingChange,
	progress backingchange.Cutover,
	recovered backupruntime.ManagedPostgresCandidateRecovery,
	volumeRoot string,
	staging *backupruntime.Staging,
	taskRunner runner.Runner,
	absent backingchange.ManagedPostgresDormantAdmission,
	expected pginstancebackup.RestoreCandidateTransfer,
) (backingchange.ManagedPostgresDormantAdmission, error) {
	var zero backingchange.ManagedPostgresDormantAdmission
	err := exchange.withPostgresCandidateSource(
		ctx,
		assignment,
		bound,
		started,
		recovered.Effect,
		recovered.GrantRevision,
		staging,
		func(engine backupruntime.PostgresInstanceCandidateDependencies, requireSourceReleased func() error) error {
			if err := requireSourceReleased(); err != nil {
				return err
			}
			request, err := executionplan.EncodeManagedPostgresCandidateTransferRequest(
				started,
				recovered.GrantRevision,
				bound.ManagedEndpointInput,
			)
			if err != nil {
				return err
			}
			transfer, err := exchange.exchangeManagedPostgresDormancy(ctx, request)
			if err != nil {
				return err
			}
			if transfer.RecoveryRevision != absent.RecoveryRevision ||
				transfer.ShutdownRevision != absent.ShutdownRevision {
				return invalidManagedPostgresRecovery()
			}
			adopted, err := backupruntime.AdoptManagedPostgresCandidate(
				ctx,
				assignment,
				started,
				recovered,
				transfer,
				volumeRoot,
				engine,
			)
			if err != nil {
				return err
			}
			if adopted != expected {
				return invalidManagedPostgresRecovery()
			}
			return nil
		},
	)
	if err != nil {
		return zero, err
	}
	proof, err := backupruntime.RequireManagedPostgresCandidateAddress(
		ctx,
		taskRunner,
		started.Executor,
		backupruntime.ManagedCandidateAddressInput{
			Attempt: started, Plan: bound.Plan, Progress: progress, GrantRevision: recovered.GrantRevision,
			Reviewed: *bound.ManagedEndpoint, AuthorityInput: bound.ManagedEndpointInput, RuntimeInput: assignment.GetRuntimeInput(),
			PriorAbsenceInput: assignment.GetPriorAbsenceInput(),
		},
	)
	if err != nil {
		return zero, err
	}
	admission, err := exchange.requestManagedPostgresDormancy(ctx, started, recovered, bound.ManagedEndpointInput,
		&backingchange.ManagedPostgresDormantCandidatePreflight{Plan: proof.Plan, Authority: proof.Authority,
			Storage: backingchange.PostgresStorageIdentity{
				Device: expected.DataDevice,
				Inode:  expected.DataInode,
			}, Address: proof.Observation})
	if err != nil {
		return zero, err
	}
	if admission.Absent || admission.RecoveryRevision != absent.RecoveryRevision ||
		admission.ShutdownRevision != absent.ShutdownRevision {
		return zero, invalidManagedPostgresRecovery()
	}
	return admission, nil
}

func (exchange *nativeExchange) requestManagedPostgresDormancy(
	ctx context.Context,
	started workexecution.Attempt,
	recovered backupruntime.ManagedPostgresCandidateRecovery,
	authority workexecution.Input,
	preflight *backingchange.ManagedPostgresDormantCandidatePreflight,
) (backingchange.ManagedPostgresDormantAdmission, error) {
	var zero backingchange.ManagedPostgresDormantAdmission
	request, err := executionplan.EncodeManagedPostgresDormantRequest(
		started,
		recovered.GrantRevision,
		authority,
		preflight,
	)
	if err != nil {
		return zero, err
	}
	admission, err := exchange.exchangeManagedPostgresDormancy(ctx, request)
	if err != nil {
		return zero, err
	}
	if admission.Effect != recovered.Effect ||
		!admission.Absent && admission.Preflight.Address.ObservedAt.Before(recovered.Shutdown.FinishedAt) {
		return zero, invalidManagedPostgresRecovery()
	}
	return admission, nil
}

func (exchange *nativeExchange) exchangeManagedPostgresDormancy(
	ctx context.Context,
	request *agentpb.BackingChangeManagedPostgresDormantRequest,
) (backingchange.ManagedPostgresDormantAdmission, error) {
	var zero backingchange.ManagedPostgresDormantAdmission
	_, key, err := backingChangeProofResponseKey(
		false,
		request.GetGrantRevision(),
		request,
		"",
		managedPostgresDormancyKind,
	)
	if err != nil {
		return zero, err
	}
	reply, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresDormantRequest{
			BackingChangeManagedPostgresDormantRequest: request,
		}},
		request.GetAttempt(),
		managedPostgresDormancyKind,
		key,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenManagedPostgresDormantGrant(reply.GetBackingChangeManagedPostgresDormantGrant(), request)
}
