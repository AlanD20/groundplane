package backingchange

import (
	"bytes"
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedOriginalRetirementKind = "backing-change-managed-postgres-original-retirement"
	managedOriginalRetiredKind    = "backing-change-managed-postgres-original-retired"
)

type ManagedPostgresOriginalRetirementObservation struct {
	Candidate       executionplan.DormantBackingCandidate
	Fenced          PostgresFencePresent
	CandidateAbsent bool
	VolumeAbsent    bool
	DirectoryAbsent bool
	EndpointEpoch   uint64
	ConfigSHA256    string
	ObservedAt      time.Time
}

type PreparedManagedPostgresOriginalRetirement struct {
	Change               workqueue.Change
	VerifiedRevision     int64
	FenceRevision        int64
	PhaseRevision        int64
	PriorCleanupRevision int64
	AdmittedAt           time.Time
	ExpiresAt            time.Time
	ReplayRevision       int64
}

type ManagedPostgresOriginalRetiredReport struct {
	CleanupRevision int64
	Observation     ManagedPostgresOriginalRetirementObservation
	Private         executionplan.InterruptedPostgresCandidateReadback
}

type managedOriginalRetired struct {
	Basis           managedOriginalRetirementBasis                     `json:"basis"`
	Replacement     workexecution.Identity                             `json:"replacement"`
	Process         [16]byte                                           `json:"process"`
	CleanupRevision int64                                              `json:"cleanup_revision"`
	Observation     ManagedPostgresOriginalRetirementObservation       `json:"observation"`
	Private         executionplan.InterruptedPostgresCandidateReadback `json:"private"`
	RecordedAt      time.Time                                          `json:"recorded_at"`
}

type managedOriginalRetirementBasis struct {
	Forward          AttemptRef                            `json:"forward"`
	Plan             workexecution.Input                   `json:"plan"`
	Authority        workexecution.Input                   `json:"authority"`
	Candidate        executionplan.DormantBackingCandidate `json:"candidate"`
	Fenced           PostgresFencePresent                  `json:"fenced"`
	VerifiedRevision int64                                 `json:"verified_revision"`
	FenceRevision    int64                                 `json:"fence_revision"`
	PhaseRevision    int64                                 `json:"phase_revision"`
}

type managedOriginalRetirementGrant struct {
	Basis                managedOriginalRetirementBasis               `json:"basis"`
	Replacement          workexecution.Identity                       `json:"replacement"`
	Process              [16]byte                                     `json:"process"`
	Before               ManagedPostgresOriginalRetirementObservation `json:"before"`
	PriorCleanupRevision int64                                        `json:"prior_cleanup_revision"`
	AdmittedAt           time.Time                                    `json:"admitted_at"`
	ExpiresAt            time.Time                                    `json:"expires_at"`
}

func managedOriginalRetirementKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-managed-original/" + ref.AttemptID + "/retirement"
}

func managedOriginalRetirementGrantKey(ref AttemptRef, replacement workexecution.Identity) string {
	return managedOriginalRetirementKey(ref) + "/" + strconv.FormatUint(replacement.Generation, 10)
}

func managedOriginalRetiredKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-managed-original/" + ref.AttemptID + "/retired"
}

// PrepareManagedPostgresOriginalRetirement grants removal of only the verified
// dormant candidate while the original is stopped. A repeated delivery can
// only inspect absence. A newer process may continue the exact same ordered
// removal. No original restart can be derived from this grant.
func (repository *Repository) PrepareManagedPostgresOriginalRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	observed *ManagedPostgresOriginalRetirementObservation,
	at time.Time,
) (PreparedManagedPostgresOriginalRetirement, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PreparedManagedPostgresOriginalRetirement{}, err
	}
	scope, err := repository.readManagedPostgresOriginalRecovery(ctx, ref, loaded, replacement)
	if err != nil {
		return PreparedManagedPostgresOriginalRetirement{}, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	return repository.prepareManagedPostgresOriginalRetirement(ctx, ref, loaded, scope, replacement, observed, at.UTC())
}

func (repository *Repository) prepareManagedPostgresOriginalRetirement(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	scope ManagedPostgresOriginalRecovery,
	replacement workexecution.Identity,
	observed *ManagedPostgresOriginalRetirementObservation,
	at time.Time,
) (PreparedManagedPostgresOriginalRetirement, error) {
	var zero PreparedManagedPostgresOriginalRetirement
	checkpoint := loaded.view.Checkpoint.Record
	if !recordcodec.IsCanonicalUTC(at) || at.Before(checkpoint.RecordedAt) {
		return zero, conflict("Managed PostgreSQL original retirement requires a current admission time")
	}
	basis := managedOriginalRetirementBasis{Forward: ref, Plan: scope.Forward.Input, Authority: scope.AuthorityInput,
		Candidate: scope.Candidate, Fenced: scope.Fenced, VerifiedRevision: scope.VerifiedRevision, FenceRevision: scope.FenceRevision,
		PhaseRevision: scope.PhaseRevision}
	key, marker := managedOriginalRetirementGrantKey(ref, replacement), managedOriginalRetirementKey(ref)
	revision := loaded.view.Work.ReadRevision
	retiredKey := managedOriginalRetiredKey(ref)
	rows, err := repository.readExact(ctx, revision, marker, key, retiredKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := append(scope.Conditions, keyvalue.Condition{Key: marker, ModRevision: rollbackOptionalRevision(rows[0])},
		keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[1])},
		keyvalue.Condition{Key: retiredKey, ModRevision: rollbackOptionalRevision(rows[2])})
	var priorCleanup int64
	if row := rows[0]; row != nil {
		first, err := decode[managedOriginalRetirementGrant](managedOriginalRetirementKind, row, marker, revision)
		if err != nil || row.Version != 1 || row.ModRevision <= scope.PhaseRevision || first.Basis != basis ||
			first.PriorCleanupRevision != 0 || !validManagedOriginalRetirementOrigin(first, at, checkpoint.RecordedAt) ||
			!validManagedOriginalRetirementObservation(
				scope,
				first.Before,
				false,
			) || first.Replacement.Generation > replacement.Generation {
			return zero, conflict("Managed PostgreSQL candidate retirement differs from its first authorization")
		}
		if first.Replacement.Generation < replacement.Generation {
			priorCleanup = row.ModRevision
		} else if first.Replacement != replacement || first.Process != scope.process || rows[1] == nil ||
			rows[1].ModRevision != row.ModRevision || !bytes.Equal(rows[1].Value, row.Value) {
			return zero, conflict("Managed PostgreSQL candidate retirement changed the original replacement process")
		}
	} else if rows[1] != nil {
		return zero, conflict("Managed PostgreSQL candidate retirement is missing its original authorization")
	}
	result := PreparedManagedPostgresOriginalRetirement{Change: workqueue.Change{Conditions: guards},
		VerifiedRevision: scope.VerifiedRevision, FenceRevision: scope.FenceRevision, PhaseRevision: scope.PhaseRevision,
		PriorCleanupRevision: priorCleanup}
	if row := rows[1]; row != nil {
		saved, err := decode[managedOriginalRetirementGrant](managedOriginalRetirementKind, row, key, revision)
		if err != nil || row.Version != 1 || row.ModRevision <= max(scope.PhaseRevision, priorCleanup) ||
			saved.Basis != basis ||
			saved.Replacement != replacement ||
			saved.Process != scope.process ||
			saved.PriorCleanupRevision != priorCleanup ||
			!validManagedOriginalRetirementOrigin(saved, at, checkpoint.RecordedAt) ||
			!validManagedOriginalRetirementObservation(scope, saved.Before, priorCleanup > 0) {
			return zero, conflict(
				"Managed PostgreSQL candidate retirement replay differs from its durable original grant",
			)
		}
		result.AdmittedAt, result.ExpiresAt, result.ReplayRevision = saved.AdmittedAt, saved.ExpiresAt, row.ModRevision
		return result, nil
	}
	if rows[2] != nil {
		return zero, conflict("Managed PostgreSQL candidate retirement is already recorded")
	}
	if observed == nil || !validManagedOriginalRetirementObservation(scope, *observed, priorCleanup > 0) ||
		observed.ObservedAt.Before(
			checkpoint.RecordedAt,
		) || observed.ObservedAt.After(at) || at.Sub(observed.ObservedAt) > 30*time.Second {
		return zero, conflict(
			"Managed PostgreSQL candidate retirement requires fresh dormant or previously admitted removal evidence",
		)
	}
	grant := managedOriginalRetirementGrant{Basis: basis, Replacement: replacement, Process: scope.process,
		Before: *observed, PriorCleanupRevision: priorCleanup, AdmittedAt: at, ExpiresAt: at.Add(executionplan.ManagedPostgresDormantCleanupWindow)}
	raw, err := encode(managedOriginalRetirementKind, grant)
	if err != nil {
		return zero, err
	}
	result.AdmittedAt, result.ExpiresAt = grant.AdmittedAt, grant.ExpiresAt
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	if priorCleanup == 0 {
		result.Change.Mutations = append(
			result.Change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: marker, Value: raw},
		)
	}
	return result, nil
}

// PrepareManagedPostgresOriginalRetired records exact absence of the adopted
// candidate and its private stage. It retains all Work and storage claims.
func (repository *Repository) PrepareManagedPostgresOriginalRetired(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, report ManagedPostgresOriginalRetiredReport, at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	scope, err := repository.readManagedPostgresOriginalRecovery(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	at = at.UTC()
	grant, err := repository.prepareManagedPostgresOriginalRetirement(ctx, ref, loaded, scope, replacement, nil, at)
	if err != nil {
		return zero, err
	}
	observed := report.Observation
	if grant.ReplayRevision <= 0 || grant.ReplayRevision != report.CleanupRevision ||
		!validManagedOriginalRetirementObservation(scope, observed, true) ||
		!observed.CandidateAbsent || !observed.VolumeAbsent || !observed.DirectoryAbsent || observed.ObservedAt.Before(grant.AdmittedAt) ||
		observed.ObservedAt.After(at) {
		return zero, conflict(
			"Managed PostgreSQL candidate retirement did not prove exact absence under its committed grant",
		)
	}
	privateGuard, err := repository.readManagedOriginalPrivateRetirement(
		ctx,
		ref,
		revision,
		scope,
		report.Private,
		report.CleanupRevision,
		observed.ObservedAt,
		at,
	)
	if err != nil {
		return zero, err
	}
	grant.Change.Conditions, err = keyvalue.MergeExactGuards(
		grant.Change.Conditions,
		[]keyvalue.Condition{privateGuard},
	)
	if err != nil {
		return zero, err
	}
	record := managedOriginalRetired{
		Basis: managedOriginalRetirementBasis{Forward: ref, Plan: scope.Forward.Input, Authority: scope.AuthorityInput,
			Candidate: scope.Candidate, Fenced: scope.Fenced, VerifiedRevision: scope.VerifiedRevision, FenceRevision: scope.FenceRevision,
			PhaseRevision: scope.PhaseRevision},
		Replacement:     replacement,
		Process:         scope.process,
		CleanupRevision: report.CleanupRevision,
		Observation:     observed,
		Private:         report.Private,
		RecordedAt:      at,
	}
	key := managedOriginalRetiredKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		saved, err := decode[managedOriginalRetired](managedOriginalRetiredKind, row, key, revision)
		record.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= report.CleanupRevision || saved != record ||
			!recordcodec.IsCanonicalUTC(
				saved.RecordedAt,
			) || saved.RecordedAt.Before(observed.ObservedAt) || saved.RecordedAt.After(at) {
			return zero, conflict("Managed PostgreSQL retired candidate observation differs from its first receipt")
		}
		return PreparedReceipt{Change: grant.Change, ReplayRevision: row.ModRevision}, nil
	}
	if at.Sub(observed.ObservedAt) > 30*time.Second {
		return zero, conflict("Managed PostgreSQL retired candidate observation expired before receipt")
	}
	raw, err := encode(managedOriginalRetiredKind, record)
	if err != nil {
		return zero, err
	}
	grant.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return PreparedReceipt{Change: grant.Change}, nil
}

func (repository *Repository) readManagedOriginalPrivateRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope ManagedPostgresOriginalRecovery,
	private executionplan.InterruptedPostgresCandidateReadback,
	cleanupRevision int64,
	adoptedObservedAt, at time.Time,
) (keyvalue.Condition, error) {
	key := CandidateLaunchKey(ref.WorkID)
	if stopped := scope.logicalPrivate; stopped != nil {
		if stopped.launch.GetPostgresLogical() == nil || stopped.launchRevision <= scope.CandidateGrant ||
			stopped.launchRevision >= scope.VerifiedRevision || private.ObservedAt.Before(adoptedObservedAt) ||
			private.ObservedAt.After(at) ||
			!matchesPostgresCandidateCleanupReadback(private, ref, scope.Plan, scope.CandidateGrant, cleanupRevision,
				stopped.launch.GetContainerId()) {
			return keyvalue.Condition{}, conflict(
				"Managed PostgreSQL candidate retirement requires the exact private import helper and stage to be absent",
			)
		}
		return keyvalue.Condition{Key: key, ModRevision: stopped.launchRevision}, nil
	}
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	launch, launched, err := readPostgresCleanupLaunch(rows[0], key, scope.CandidateGrant, revision, scope.Forward)
	if err != nil || launch.GetPostgres() == nil || launched <= scope.CandidateGrant ||
		launched >= scope.VerifiedRevision ||
		private.ObservedAt.Before(adoptedObservedAt) ||
		private.ObservedAt.After(at) ||
		!matchesPostgresCandidateCleanupReadback(
			private,
			ref,
			scope.Plan,
			scope.CandidateGrant,
			cleanupRevision,
			launch.GetContainerId(),
		) {
		return keyvalue.Condition{}, conflict(
			"Managed PostgreSQL candidate retirement requires the exact private restore helper and stage to be absent",
		)
	}
	return keyvalue.Condition{Key: key, ModRevision: launched}, nil
}

func validManagedOriginalRetirementOrigin(saved managedOriginalRetirementGrant, at, checkpoint time.Time) bool {
	replacement := saved.Replacement
	return replacement.Validate() == nil && replacement.Executor == workexecution.Agent &&
		replacement.HostID == saved.Basis.Forward.Executor.HostID && replacement.Generation > saved.Basis.Forward.Executor.Generation &&
		saved.Process != ([16]byte{}) && recordcodec.IsCanonicalUTC(saved.AdmittedAt) && recordcodec.IsCanonicalUTC(saved.ExpiresAt) &&
		!saved.AdmittedAt.After(at) && !saved.AdmittedAt.Before(checkpoint) &&
		saved.ExpiresAt.Equal(saved.AdmittedAt.Add(executionplan.ManagedPostgresDormantCleanupWindow)) &&
		!saved.Before.ObservedAt.Before(checkpoint) && !saved.Before.ObservedAt.After(saved.AdmittedAt) &&
		saved.AdmittedAt.Sub(saved.Before.ObservedAt) <= 30*time.Second
}

func validManagedOriginalRetirementObservation(scope ManagedPostgresOriginalRecovery,
	observed ManagedPostgresOriginalRetirementObservation, allowPartial bool,
) bool {
	return observed.Candidate == scope.Candidate && observed.Fenced == scope.Fenced &&
		observed.EndpointEpoch == scope.Original.Route.Generation && observed.ConfigSHA256 == scope.Original.ConfigSHA256 &&
		recordcodec.IsCanonicalUTC(observed.ObservedAt) && !observed.ObservedAt.Before(scope.Fenced.FinishedAt) &&
		(allowPartial || !observed.CandidateAbsent) &&
		(observed.CandidateAbsent || !observed.VolumeAbsent) && (observed.VolumeAbsent || !observed.DirectoryAbsent)
}
