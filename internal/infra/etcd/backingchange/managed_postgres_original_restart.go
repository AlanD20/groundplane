package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedOriginalRestartKind = "backing-change-managed-postgres-original-restart"

type ManagedPostgresOriginalRestartPreflight struct {
	RetiredRevision int64                `json:"retired_revision"`
	FenceRevision   int64                `json:"fence_revision"`
	PhaseRevision   int64                `json:"phase_revision"`
	Fenced          PostgresFencePresent `json:"fenced"`
	ObservedAt      time.Time            `json:"observed_at"`
}

type PreparedManagedPostgresOriginalRestart struct {
	Change         workqueue.Change
	Preflight      ManagedPostgresOriginalRestartPreflight
	AdmittedBy     workexecution.Identity
	AdmittedAt     time.Time
	ExpiresAt      time.Time
	ReplayRevision int64
}

type managedOriginalRestart struct {
	Attempt        AttemptRef                              `json:"attempt"`
	Replacement    workexecution.Identity                  `json:"replacement"`
	Process        [16]byte                                `json:"process"`
	ArtifactSHA256 string                                  `json:"artifact_sha256"`
	Preflight      ManagedPostgresOriginalRestartPreflight `json:"preflight"`
	AdmittedAt     time.Time                               `json:"admitted_at"`
	ExpiresAt      time.Time                               `json:"expires_at"`
}

func managedOriginalRestartKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-managed-original/" + ref.AttemptID + "/restart"
}

// PrepareManagedPostgresOriginalRestart assigns one bounded Start of the
// retained original after the exact candidate has been retired. A replay may
// only inspect that original Start, including after Agent replacement.
func (repository *Repository) PrepareManagedPostgresOriginalRestart(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, preflight *ManagedPostgresOriginalRestartPreflight, at time.Time,
) (PreparedManagedPostgresOriginalRestart, error) {
	var zero PreparedManagedPostgresOriginalRestart
	scope, err := repository.ReadManagedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	at = at.UTC()
	retired, retiredRevision, guards, err := repository.readManagedPostgresOriginalRetired(
		ctx,
		ref,
		revision,
		scope,
		replacement,
		at,
	)
	if err != nil {
		return zero, err
	}
	artifact, err := repository.readManagedPostgresOriginalArtifact(ctx, revision, scope)
	if err != nil {
		return zero, err
	}
	defer clear(artifact.Artifact)
	key := managedOriginalRestartKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])}
	guards, err = JoinPostgresCredentialReadConditions(artifact.Conditions, guards, []keyvalue.Condition{guard})
	if err != nil {
		return zero, err
	}
	valid := func(check ManagedPostgresOriginalRestartPreflight, admitted time.Time) bool {
		return check.RetiredRevision == retiredRevision && check.FenceRevision == scope.FenceRevision &&
			check.PhaseRevision == scope.PhaseRevision && check.Fenced == scope.Fenced &&
			recordcodec.IsCanonicalUTC(check.ObservedAt) && recordcodec.IsCanonicalUTC(admitted) &&
			!check.ObservedAt.Before(retired.Observation.ObservedAt) && !check.ObservedAt.After(admitted) &&
			admitted.Sub(check.ObservedAt) <= 30*time.Second
	}
	result := PreparedManagedPostgresOriginalRestart{Change: workqueue.Change{Conditions: guards}}
	if row := rows[0]; row != nil {
		saved, err := decode[managedOriginalRestart](managedOriginalRestartKind, row, key, revision)
		if err != nil || row.Version != 1 || row.ModRevision <= retiredRevision || saved.Attempt != ref ||
			saved.ArtifactSHA256 != scope.Original.PrimaryArtifactSHA256 || !valid(saved.Preflight, saved.AdmittedAt) ||
			saved.AdmittedAt.After(at) || !recordcodec.IsCanonicalUTC(saved.ExpiresAt) ||
			!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(executionplan.ManagedPostgresDormantCleanupWindow)) ||
			!validManagedOriginalRecoveryProcess(ref, saved.Replacement, saved.Process, replacement, scope.process) {
			return zero, conflict("Managed PostgreSQL original start differs from its single durable admission")
		}
		result.Preflight, result.AdmittedAt, result.ExpiresAt, result.ReplayRevision =
			saved.Preflight, saved.AdmittedAt, saved.ExpiresAt, row.ModRevision
		result.AdmittedBy = saved.Replacement
		return result, nil
	}
	if preflight == nil || !valid(*preflight, at) {
		return zero, conflict(
			"Managed PostgreSQL original start requires fresh fenced predecessor evidence after candidate retirement",
		)
	}
	record := managedOriginalRestart{Attempt: ref, Replacement: replacement, Process: scope.process,
		ArtifactSHA256: scope.Original.PrimaryArtifactSHA256, Preflight: *preflight, AdmittedAt: at,
		ExpiresAt: at.Add(executionplan.ManagedPostgresDormantCleanupWindow)}
	raw, err := encode(managedOriginalRestartKind, record)
	if err != nil {
		return zero, err
	}
	result.Preflight, result.AdmittedAt, result.ExpiresAt = record.Preflight, record.AdmittedAt, record.ExpiresAt
	result.AdmittedBy = replacement
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return result, nil
}

func (repository *Repository) readManagedPostgresOriginalRetired(ctx context.Context, ref AttemptRef, revision int64,
	scope ManagedPostgresOriginalRecovery, replacement workexecution.Identity, at time.Time,
) (managedOriginalRetired, int64, []keyvalue.Condition, error) {
	var zero managedOriginalRetired
	key := managedOriginalRetiredKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	retired, err := decode[managedOriginalRetired](managedOriginalRetiredKind, rows[0], key, revision)
	basis := managedOriginalRetirementBasis{Forward: ref, Plan: scope.Forward.Input, Authority: scope.AuthorityInput,
		Candidate: scope.Candidate, Fenced: scope.Fenced, VerifiedRevision: scope.VerifiedRevision, FenceRevision: scope.FenceRevision,
		PhaseRevision: scope.PhaseRevision}
	if err != nil || rows[0].Version != 1 || retired.Basis != basis ||
		retired.CleanupRevision <= scope.PhaseRevision || rows[0].ModRevision <= retired.CleanupRevision ||
		!validManagedOriginalRecoveryProcess(ref, retired.Replacement, retired.Process, replacement, scope.process) ||
		!validManagedOriginalRetirementObservation(scope, retired.Observation, true) ||
		!retired.Observation.CandidateAbsent || !retired.Observation.VolumeAbsent || !retired.Observation.DirectoryAbsent ||
		!recordcodec.IsCanonicalUTC(retired.RecordedAt) || retired.RecordedAt.After(at) ||
		retired.RecordedAt.Before(retired.Observation.ObservedAt) ||
		retired.RecordedAt.Sub(retired.Observation.ObservedAt) > 30*time.Second {
		return zero, 0, nil, conflict(
			"Managed PostgreSQL original start requires the intact candidate retirement receipt",
		)
	}
	marker, grantKey := managedOriginalRetirementKey(ref), managedOriginalRetirementGrantKey(ref, retired.Replacement)
	grants, err := repository.readExact(ctx, revision, marker, grantKey)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(grants)
	first, err := decode[managedOriginalRetirementGrant](managedOriginalRetirementKind, grants[0], marker, revision)
	if err != nil || grants[0].Version != 1 || grants[0].ModRevision <= scope.PhaseRevision || first.Basis != basis ||
		first.PriorCleanupRevision != 0 || !validManagedOriginalRetirementOrigin(first, at, scope.Fenced.FinishedAt) ||
		!validManagedOriginalRetirementObservation(scope, first.Before, false) {
		return zero, 0, nil, conflict("Managed PostgreSQL original start lost the first candidate retirement custody")
	}
	var priorCleanup int64
	if first.Replacement.Generation < retired.Replacement.Generation {
		priorCleanup = grants[0].ModRevision
	} else if first.Replacement != retired.Replacement || first.Process != retired.Process || grants[0].ModRevision != retired.CleanupRevision {
		return zero, 0, nil, conflict("Managed PostgreSQL original start changed the first retirement owner")
	}
	grant, err := decode[managedOriginalRetirementGrant](managedOriginalRetirementKind, grants[1], grantKey, revision)
	if err != nil || grants[1].Version != 1 || grants[1].ModRevision != retired.CleanupRevision ||
		retired.CleanupRevision <= priorCleanup || grant.Basis != basis || grant.Replacement != retired.Replacement ||
		grant.Process != retired.Process || grant.PriorCleanupRevision != priorCleanup ||
		(priorCleanup == 0 && grant != first) || !validManagedOriginalRetirementOrigin(grant, at, scope.Fenced.FinishedAt) ||
		!validManagedOriginalRetirementObservation(
			scope,
			grant.Before,
			priorCleanup > 0,
		) || retired.Observation.ObservedAt.Before(grant.AdmittedAt) {
		return zero, 0, nil, conflict("Managed PostgreSQL original start lost the exact candidate removal grant")
	}
	privateGuard, err := repository.readManagedOriginalPrivateRetirement(ctx, ref, revision, scope, retired.Private,
		retired.CleanupRevision, retired.Observation.ObservedAt, retired.RecordedAt)
	if err != nil {
		return zero, 0, nil, err
	}
	return retired, rows[0].ModRevision, []keyvalue.Condition{
		{Key: key, ModRevision: rows[0].ModRevision}, {Key: marker, ModRevision: grants[0].ModRevision},
		{Key: grantKey, ModRevision: grants[1].ModRevision}, privateGuard,
	}, nil
}

func validManagedOriginalRecoveryProcess(ref AttemptRef, previous workexecution.Identity, previousProcess [16]byte,
	current workexecution.Identity, currentProcess [16]byte,
) bool {
	return previous.Validate() == nil && previous.Executor == workexecution.Agent &&
		previous.HostID == ref.Executor.HostID &&
		previous.Generation > ref.Executor.Generation &&
		previousProcess != ([16]byte{}) &&
		(previous.Generation < current.Generation || previous == current && previousProcess == currentProcess)
}
