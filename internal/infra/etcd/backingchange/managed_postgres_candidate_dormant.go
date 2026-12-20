package backingchange

import (
	"context"
	"crypto/sha256"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedPostgresDormantCandidateAdmissionKind = "backing-change-managed-postgres-dormant-candidate"
	managedPostgresCandidateAddressMaximumAge    = 30 * time.Second
)

type PreparedManagedPostgresDormantCandidate struct {
	Change           workqueue.Change
	Effect           change.Effect
	Authority        change.ManagedEndpointAuthority
	AuthorityInput   workexecution.Input
	Preflight        change.ManagedPostgresDormantCandidatePreflight
	RecoveryRevision int64
	ShutdownRevision int64
	AdmittedAt       time.Time
	ReplayRevision   int64
	Absent           bool
	transfer         storedManagedPostgresCandidateTransfer
	transferRevision int64
}

type storedManagedPostgresDormantCandidate struct {
	Attempt          AttemptRef                                      `json:"attempt"`
	Effect           change.Effect                                   `json:"effect"`
	GrantRevision    int64                                           `json:"grant_revision"`
	RecoveryRevision int64                                           `json:"recovery_revision"`
	ShutdownRevision int64                                           `json:"shutdown_revision"`
	TransferRevision int64                                           `json:"transfer_revision,omitempty"`
	Preflight        change.ManagedPostgresDormantCandidatePreflight `json:"preflight"`
	AdmittedAt       time.Time                                       `json:"admitted_at"`
}

func managedPostgresDormantCandidateAdmissionKey(workID string) string {
	return StateKey(workID) + "/managed-postgres-dormant-candidate"
}

// PrepareManagedPostgresDormantCandidateDispatch admits only creation of the
// sealed dormant candidate on the verified vacant private address. Its caller
// must join authenticated session guards before committing the returned
// change. This does not start either runtime or change the endpoint. A nil
// preflight only looks up the committed admission and reports exact absence.
func (repository *Repository) PrepareManagedPostgresDormantCandidateDispatch(
	ctx context.Context,
	ref AttemptRef,
	revision,
	grantRevision int64,
	preflight *change.ManagedPostgresDormantCandidatePreflight,
	at time.Time,
) (PreparedManagedPostgresDormantCandidate, error) {
	var zero PreparedManagedPostgresDormantCandidate
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, pending := loaded.state.Plan, loaded.state.Cutover.Pending
	if plan.Mode != change.Managed || !plan.Operation.ReplacesFromRecoveryPoint() ||
		grantRevision <= 0 || grantRevision != loaded.stateRevision || len(loaded.state.Cutover.Receipts) != 0 ||
		pending == nil || pending.Step != change.VerifyCandidate ||
		pending.Sequence != 1 ||
		loaded.view.Checkpoint.Record == nil ||
		!backupruntime.ValidBackupRuntimeInstant(at) ||
		at.Before(loaded.view.Checkpoint.Record.RecordedAt) {
		return zero, invalidManagedPostgresDormantCandidate()
	}
	authority, reference, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, pending.Sequence, at)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(grant.Inputs)
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		authority,
		reference,
		ref.Executor.HostID,
		grant.Inputs.Runtime,
	)
	if err != nil {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, err
	}
	if grant.ReplayRevision != grantRevision || grant.Effect != *pending || len(grant.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidManagedPostgresDormantCandidate()
	}
	prior, err := executionplan.OpenManagedPostgresRestorePrior(
		grant.Inputs.PriorRuntime,
		grant.Inputs.PriorAbsence,
		plan,
		authority,
		runtime.GetCompose().GetAuthorizedVolumeDir(),
	)
	if err != nil {
		return zero, err
	}
	prepared, err := repository.prepareManagedPostgresDormantCandidate(
		ctx,
		loaded,
		ref,
		revision,
		grant.PreparedGrant,
		authority,
		reference,
		authorityGuard,
		[sha256.Size]byte(runtime.GetLocalImageIdSha256()),
		preflight,
		at,
	)
	if err != nil {
		return zero, err
	}
	if !prepared.Absent && prepared.Preflight.Storage == prior.Topology.PrimaryStorage {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidManagedPostgresDormantCandidate()
	}
	if prepared.transfer.Storage == prior.Topology.PrimaryStorage {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidManagedPostgresCandidateTransfer()
	}
	return prepared, nil
}

func (repository *Repository) prepareManagedPostgresDormantCandidate(
	ctx context.Context,
	loaded snapshot,
	ref AttemptRef,
	revision int64,
	grant PreparedGrant,
	authority change.ManagedEndpointAuthority,
	reference workexecution.Input,
	authorityGuard keyvalue.Condition,
	image [sha256.Size]byte,
	requested *change.ManagedPostgresDormantCandidatePreflight,
	at time.Time,
) (PreparedManagedPostgresDormantCandidate, error) {
	var zero PreparedManagedPostgresDormantCandidate
	recoveryKey, shutdownKey := CandidateLaunchKey(
		ref.WorkID,
	)+"/postgres-recovery", CandidateLaunchKey(
		ref.WorkID,
	)+"/postgres-shutdown"
	actionKey := managedPostgresDormantCandidateAdmissionKey(ref.WorkID)
	transferKey := managedPostgresCandidateTransferKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, recoveryKey, shutdownKey, actionKey, transferKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	recoveryValue, shutdownValue, actionValue, transferValue := values[0], values[1], values[2], values[3]
	recovered, err := readCandidateCheckpoint[executionplan.PostgresRecoveryObservation](
		recoveryValue,
		recoveryKey,
		grant.ReplayRevision,
		revision,
	)
	if err != nil {
		return zero, err
	}
	stopped, err := readCandidateCheckpoint[executionplan.PostgresShutdownObservation](
		shutdownValue,
		shutdownKey,
		recoveryValue.ModRevision,
		revision,
	)
	if err != nil {
		return zero, err
	}
	attempt := loaded.view.Attempt.Attempt
	if attempt.StartedAt == nil || recovered.StartedAt.Before(*attempt.StartedAt) || recovered.ImageID != image ||
		(recovered.LogicalRestoreToolVersion != "") != (loaded.state.Plan.Operation == change.ReplaceWithDatabase) ||
		executionplan.ValidatePostgresShutdownObservation(stopped, recovered, attempt.Deadline, at) != nil {
		return zero, invalidManagedPostgresDormantCandidate()
	}
	// Recheck the canonical typed shape before using the recovered storage as
	// authority for creating another container against that exact inode.
	if _, err := executionplan.DecodePostgresRecoveryObservation(executionplan.EncodePostgresRecoveryObservation(recovered)); err != nil {
		return zero, err
	}
	expected := storedManagedPostgresDormantCandidate{
		Attempt:          ref,
		Effect:           grant.Effect,
		GrantRevision:    grant.ReplayRevision,
		RecoveryRevision: recoveryValue.ModRevision,
		ShutdownRevision: shutdownValue.ModRevision,
		TransferRevision: keyvalue.RevisionOf(transferValue),
		AdmittedAt:       at,
	}
	transfer, err := openManagedPostgresCandidateTransfer(
		transferValue,
		transferKey,
		revision,
		storedManagedPostgresCandidateTransfer{
			Attempt: ref, Effect: grant.Effect, AuthorityInput: reference, GrantRevision: grant.ReplayRevision,
			RecoveryRevision: expected.RecoveryRevision, ShutdownRevision: expected.ShutdownRevision,
			Storage:      change.PostgresStorageIdentity{Device: recovered.PayloadDevice, Inode: recovered.DataInode},
			PayloadInode: recovered.PayloadInode, AdmittedAt: at,
		},
		stopped.FinishedAt,
		attempt.Deadline,
	)
	if err != nil {
		return zero, err
	}
	guards := []keyvalue.Condition{authorityGuard, {Key: recoveryKey, ModRevision: expected.RecoveryRevision},
		{
			Key:         shutdownKey,
			ModRevision: expected.ShutdownRevision,
		}, {Key: actionKey, ModRevision: keyvalue.RevisionOf(actionValue)},
		{Key: transferKey, ModRevision: expected.TransferRevision}}
	conditions, err := keyvalue.MergeExactGuards(grant.Change.Conditions, guards)
	if err != nil || len(conditions)+1 > keyvalue.MaximumOperations {
		return zero, invalidManagedPostgresDormantCandidate()
	}
	result := PreparedManagedPostgresDormantCandidate{
		Change: workqueue.Change{
			Conditions: conditions,
		}, Effect: expected.Effect, Authority: authority, AuthorityInput: reference,
		RecoveryRevision: expected.RecoveryRevision, ShutdownRevision: expected.ShutdownRevision,
		transfer: transfer, transferRevision: expected.TransferRevision,
	}
	validate := func(preflight change.ManagedPostgresDormantCandidatePreflight, acceptedAt time.Time) bool {
		return preflight.Plan == attempt.Input && preflight.Authority == reference &&
			preflight.Storage.Valid() && preflight.Storage.Device == recovered.PayloadDevice && preflight.Storage.Inode == recovered.DataInode &&
			change.ValidateManagedPostgresCandidateAddress(loaded.state.Plan, authority, preflight.Address) == nil &&
			!preflight.Address.ObservedAt.Before(
				stopped.FinishedAt,
			) && !preflight.Address.ObservedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) &&
			!preflight.Address.ObservedAt.After(
				acceptedAt,
			) && acceptedAt.Sub(preflight.Address.ObservedAt) <= managedPostgresCandidateAddressMaximumAge &&
			backupruntime.ValidBackupRuntimeInstant(acceptedAt) && acceptedAt.Before(attempt.Deadline)
	}
	if actionValue != nil {
		saved, err := decode[storedManagedPostgresDormantCandidate](
			managedPostgresDormantCandidateAdmissionKind,
			actionValue,
			actionKey,
			revision,
		)
		expected.Preflight, expected.AdmittedAt = saved.Preflight, saved.AdmittedAt
		if err != nil || actionValue.Version != 1 || actionValue.ModRevision <= expected.ShutdownRevision ||
			expected.TransferRevision != 0 &&
				(actionValue.ModRevision <= expected.TransferRevision || saved.AdmittedAt.Before(transfer.AdmittedAt)) ||
			saved != expected || saved.AdmittedAt.After(at) || !validate(saved.Preflight, saved.AdmittedAt) ||
			requested != nil && *requested != saved.Preflight {
			return zero, invalidManagedPostgresDormantCandidate()
		}
		result.Preflight, result.AdmittedAt, result.ReplayRevision = saved.Preflight, saved.AdmittedAt, actionValue.ModRevision
		return result, nil
	}
	if requested == nil {
		result.Absent = true
		return result, nil
	}
	if expected.TransferRevision == 0 || at.Before(transfer.AdmittedAt) || !validate(*requested, at) {
		return zero, invalidManagedPostgresDormantCandidate()
	}
	expected.Preflight = *requested
	raw, err := encode(managedPostgresDormantCandidateAdmissionKind, expected)
	if err != nil {
		return zero, err
	}
	result.Preflight, result.AdmittedAt = expected.Preflight, at
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: actionKey, Value: raw}}
	return result, nil
}

func invalidManagedPostgresDormantCandidate() error {
	return conflict(
		"Managed PostgreSQL dormant candidate creation requires its exact pending grant, adopted inode and fresh private address proof",
	)
}
