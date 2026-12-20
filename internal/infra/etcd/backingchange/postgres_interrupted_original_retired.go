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

const postgresOriginalRecoveryRetiredKind = "postgres-interrupted-restore-original-candidate-retired"

func postgresOriginalRecoveryRetiredKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-original-recovery/" + ref.AttemptID + "/candidate-retired"
}

// InterruptedPostgresOriginalCandidateRetired names the same retained
// original clean stop and the exact never-started candidate whose container,
// managed volume and adopted inode were confirmed absent.
type InterruptedPostgresOriginalCandidateRetired struct {
	Original  PostgresFencePresent                            `json:"original"`
	Candidate executionplan.DormantPostgresRetirementReadback `json:"candidate"`
}

type storedPostgresOriginalRecoveryRetired struct {
	Attempt            AttemptRef                                  `json:"attempt"`
	Replacement        workexecution.Identity                      `json:"replacement"`
	ReplacementProcess [16]byte                                    `json:"replacement_process"`
	Plan               workexecution.Input                         `json:"plan"`
	GrantRevision      int64                                       `json:"grant_revision"`
	Readback           InterruptedPostgresOriginalCandidateRetired `json:"readback"`
	RecordedAt         time.Time                                   `json:"recorded_at"`
}

// ReadInterruptedPostgresOriginalRecoveryRetirement reopens an exact already
// committed candidate retirement grant for current replacement inspection.
// It is inspection-only, including when a later generation attests the
// physical result without inheriting the ability to dispatch removal.
func (repository *Repository) ReadInterruptedPostgresOriginalRecoveryRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
) (PreparedPostgresOriginalRecoveryRetirement, error) {
	var zero PreparedPostgresOriginalRecoveryRetirement
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	saved, grantRevision, guards, err := repository.readOriginalRecoveryRetirement(ctx, ref, revision, scope)
	if err != nil {
		return zero, err
	}
	inspection, _, _, _, err := repository.readOriginalRecoveryInspection(ctx, ref, revision, scope, saved.Replacement)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresOriginalRecoveryRetirement{
		Change:             workqueue.Change{Conditions: guards},
		GrantedTo:          saved.Replacement,
		InspectionRevision: saved.InspectionRevision,
		Observation:        inspection.Observation,
		RecordedAt:         saved.RecordedAt,
		ReplayRevision:     grantRevision,
	}, nil
}

// PrepareInterruptedPostgresOriginalRecoveryRetired records verified physical
// exclusion of the candidate. This releases no claims and grants no Start of
// the original or the candidate.
func (repository *Repository) PrepareInterruptedPostgresOriginalRecoveryRetired(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	readback InterruptedPostgresOriginalCandidateRetired,
	at time.Time,
) (PreparedPostgresOriginalRecoveryInspection, error) {
	var zero PreparedPostgresOriginalRecoveryInspection
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	grant, grantRevision, guards, err := repository.readOriginalRecoveryRetirement(ctx, ref, revision, scope)
	if err != nil {
		return zero, err
	}
	if replacement.Generation < grant.Replacement.Generation || !recordcodec.IsCanonicalUTC(at.UTC()) ||
		!matchesOriginalRecoveryRetired(scope, readback, grant, grantRevision, at) {
		return zero, conflict(
			"PostgreSQL candidate retirement readback differs from the original exclusion grant and clean stop",
		)
	}
	key := postgresOriginalRecoveryRetiredKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := storedPostgresOriginalRecoveryRetired{
		Attempt:            ref,
		Replacement:        replacement,
		ReplacementProcess: scope.process,
		Plan:               scope.Forward.Input,
		GrantRevision:      grantRevision,
		Readback:           readback,
		RecordedAt:         at.UTC(),
	}
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresOriginalRecoveryRetired](
			postgresOriginalRecoveryRetiredKind,
			row,
			key,
			revision,
		)
		expected.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= grantRevision || saved != expected ||
			!recordcodec.IsCanonicalUTC(saved.RecordedAt) || at.Before(saved.RecordedAt) ||
			saved.RecordedAt.Before(readback.Candidate.ObservedAt) ||
			saved.RecordedAt.Sub(readback.Candidate.ObservedAt) > postgresRollbackPreflightAge {
			return zero, conflict(
				"PostgreSQL candidate retired receipt differs from the first accepted physical result",
			)
		}
		return PreparedPostgresOriginalRecoveryInspection{ReplayRevision: row.ModRevision,
			Change: workqueue.Change{
				Conditions: append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision}),
			}}, nil
	}
	if at.Sub(readback.Candidate.ObservedAt) > postgresRollbackPreflightAge {
		return zero, conflict("PostgreSQL candidate retired receipt requires fresh physical exclusion evidence")
	}
	raw, err := encode(postgresOriginalRecoveryRetiredKind, expected)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresOriginalRecoveryInspection{
		Change: workqueue.Change{Conditions: append(guards, keyvalue.Condition{Key: key}),
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
	}, nil
}

func (repository *Repository) readOriginalRecoveryRetirement(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresOriginalRecoveryScope,
) (storedPostgresOriginalRecoveryRetirementGrant, int64, []keyvalue.Condition, error) {
	var zero storedPostgresOriginalRecoveryRetirementGrant
	key := postgresOriginalRecoveryRetirementGrantKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := decode[storedPostgresOriginalRecoveryRetirementGrant](
		postgresOriginalRecoveryRetirementGrantKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision <= saved.InspectionRevision || saved.Attempt != ref ||
		saved.Replacement.Validate() != nil || saved.Replacement.HostID != ref.Executor.HostID ||
		saved.Replacement.Generation <= ref.Executor.Generation || saved.Replacement.Generation > scope.Replacement.Generation ||
		saved.ReplacementProcess == [16]byte{} || saved.Plan != scope.Forward.Input || !recordcodec.IsCanonicalUTC(saved.RecordedAt) {
		return zero, 0, nil, conflict("PostgreSQL candidate retirement lacks exact retained authorization")
	}
	inspection, rev, proof, guard, err := repository.readOriginalRecoveryInspection(
		ctx,
		ref,
		revision,
		scope,
		saved.Replacement,
	)
	if err != nil || rev != saved.InspectionRevision || proof != saved.InspectionProof ||
		inspection.ReplacementProcess != saved.ReplacementProcess || !freshOriginalRecoveryRetirementInspection(inspection, saved.RecordedAt) {
		return zero, 0, nil, conflict(
			"PostgreSQL candidate retirement authority differs from the committing physical inspection",
		)
	}
	guards := append(scope.Conditions, guard, keyvalue.Condition{Key: key, ModRevision: row.ModRevision})
	return saved, row.ModRevision, guards, nil
}

func matchesOriginalRecoveryRetired(
	scope InterruptedPostgresOriginalRecoveryScope,
	observed InterruptedPostgresOriginalCandidateRetired,
	grant storedPostgresOriginalRecoveryRetirementGrant,
	grantRevision int64,
	at time.Time,
) bool {
	candidate, retired := scope.Candidate, observed.Candidate
	return observed.Original == scope.FencedOriginal && retired.ForwardAttemptID == scope.Forward.ID &&
		retired.VerifiedRevision == grant.InspectionRevision && retired.CleanupRevision == grantRevision &&
		retired.ContainerID == candidate.ContainerID && retired.VolumeID == candidate.DataVolumeID &&
		retired.DockerName == candidate.DataDockerName && retired.Device == candidate.DataDevice && retired.Inode == candidate.DataInode &&
		recordcodec.IsCanonicalUTC(
			retired.ObservedAt,
		) && !retired.ObservedAt.Before(grant.RecordedAt) && !retired.ObservedAt.After(at)
}
