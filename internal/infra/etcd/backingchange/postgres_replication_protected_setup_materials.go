package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedMaterialsKind = "backing-change-postgres-replication-protected-materials"

// PostgresReplicationProtectedMaterials records only the identities of the
// protected source and standby materials inspected by their authenticated owner.
type PostgresReplicationProtectedMaterials = change.PostgresReplicationProtectedMaterials

type postgresReplicationProtectedMaterialsBinding struct {
	Attempt                 AttemptRef          `json:"attempt"`
	Plan                    workexecution.Input `json:"plan"`
	VerifyCandidateRevision int64               `json:"verify_candidate_revision"`
	ReviewRevision          int64               `json:"review_revision"`
	AttachedRevision        int64               `json:"attached_revision"`
	SlotReceiptRevision     int64               `json:"slot_receipt_revision"`
	SeedRevision            int64               `json:"seed_revision"`
}

type storedPostgresReplicationProtectedMaterials struct {
	Binding    postgresReplicationProtectedMaterialsBinding `json:"binding"`
	Materials  PostgresReplicationProtectedMaterials        `json:"materials"`
	RecordedAt time.Time                                    `json:"recorded_at"`
}

type PreparedPostgresReplicationProtectedMaterials struct {
	Change         workqueue.Change
	Basis          PostgresReplicationProtectedSetupBasis
	Materials      PostgresReplicationProtectedMaterials
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
	installBefore  time.Time
}

func postgresReplicationProtectedMaterialsKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-materials"
}

// PreparePostgresReplicationProtectedMaterials pins the protected material
// owner's verified proof. A nil request looks up the immutable record. The
// caller authenticates the material owner and joins those session guards.
func (repository *Repository) PreparePostgresReplicationProtectedMaterials(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *PostgresReplicationProtectedMaterials,
	at time.Time,
) (PreparedPostgresReplicationProtectedMaterials, error) {
	var zero PreparedPostgresReplicationProtectedMaterials
	setup, err := repository.loadPostgresReplicationProtectedSetup(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return zero, err
	}
	return repository.preparePostgresReplicationProtectedMaterials(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		setup,
		request,
		at,
	)
}

func (repository *Repository) preparePostgresReplicationProtectedMaterials(
	ctx context.Context,
	ref AttemptRef,
	revision,
	verifyCandidateRevision int64,
	setup postgresReplicationProtectedSetup,
	request *PostgresReplicationProtectedMaterials,
	at time.Time,
) (PreparedPostgresReplicationProtectedMaterials, error) {
	var zero PreparedPostgresReplicationProtectedMaterials
	key := postgresReplicationProtectedMaterialsKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	guards, err := postgresReplicationStandbyGuards(setup.Guards, key, row)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationProtectedMaterials{
		Basis:         setup.Basis,
		Change:        workqueue.Change{Conditions: guards},
		installBefore: postgresReplicationProtectedMaterialCutoff(setup),
	}
	binding := postgresReplicationProtectedMaterialsBinding{
		Attempt:                 ref,
		Plan:                    setup.Basis.Plan,
		VerifyCandidateRevision: verifyCandidateRevision,
		ReviewRevision:          setup.ReviewRevision,
		AttachedRevision:        setup.Basis.AttachedRevision,
		SlotReceiptRevision:     setup.Basis.SlotReceiptRevision,
		SeedRevision:            setup.Basis.SeedRevision,
	}
	if row != nil {
		saved, err := decode[storedPostgresReplicationProtectedMaterials](
			postgresReplicationProtectedMaterialsKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= max(binding.AttachedRevision, binding.SeedRevision) ||
			saved.Binding != binding ||
			saved.RecordedAt.After(at) ||
			!validPostgresReplicationProtectedMaterials(saved.Materials, setup, saved.RecordedAt) ||
			request != nil && *request != saved.Materials {
			return zero, invalidPostgresReplicationProtectedSetup()
		}
		prepared.Materials, prepared.RecordedAt, prepared.ReplayRevision = saved.Materials, saved.RecordedAt, row.ModRevision
		prepared.Evidence = evidence(row.Value, binding.Plan)
		return prepared, nil
	}
	if request == nil || !validPostgresReplicationProtectedMaterials(*request, setup, at) {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	prepared.Change.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsence(
		ctx,
		revision,
		prepared.Change.Conditions,
		postgresReplicationProtectedSourceInstallKey(
			ref.WorkID,
		),
		postgresReplicationProtectedSourceReceiptKey(ref.WorkID),
		postgresReplicationStandbyCreateKey(ref.WorkID),
		postgresReplicationStandbyCreatedKey(ref.WorkID),
		postgresReplicationStandbyLaunchKey(ref.WorkID),
		postgresReplicationStandbyObservationKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationProtectedMaterialsKind, storedPostgresReplicationProtectedMaterials{
		Binding: binding, Materials: *request, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	prepared.Materials, prepared.RecordedAt, prepared.Evidence = *request, at, evidence(raw, binding.Plan)
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}

func validPostgresReplicationProtectedMaterials(material PostgresReplicationProtectedMaterials,
	setup postgresReplicationProtectedSetup, at time.Time,
) bool {
	if !freshPostgresReplicationStandbyObservation(material.ObservedAt, setup.Earliest, at) ||
		!at.Before(setup.Deadline) ||
		material.TLS.Validate() != nil ||
		!material.TLS.ExpiresAt.Equal(setup.AttemptDeadline.UTC().Truncate(time.Second)) ||
		!at.Before(material.TLS.ExpiresAt) ||
		material.SourceConfig.Validate() != nil ||
		material.StandbyConfig.Validate() != nil ||
		material.SourceFiles.Validate() != nil ||
		material.SourceConfig.ID == material.StandbyConfig.ID ||
		material.SourceConfig.SHA256 == material.StandbyConfig.SHA256 ||
		material.SourceConfig.ID == setup.Basis.Plan.ID ||
		material.StandbyConfig.ID == setup.Basis.Plan.ID ||
		material.SourceConfig.ID == setup.Basis.CandidateInput.ID ||
		material.StandbyConfig.ID == setup.Basis.CandidateInput.ID {
		return false
	}
	return true
}

func postgresReplicationProtectedMaterialCutoff(setup postgresReplicationProtectedSetup) time.Time {
	certExpiry := setup.AttemptDeadline.UTC().Truncate(time.Second)
	if certExpiry.Before(setup.Deadline) {
		return certExpiry
	}
	return setup.Deadline
}

func (repository *Repository) requirePostgresReplicationProtectedSetupAbsence(
	ctx context.Context,
	revision int64,
	guards []keyvalue.Condition,
	keys ...string,
) ([]keyvalue.Condition, error) {
	return repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		keyvalue.MaximumOperations,
		guards,
		keys...)
}

func (repository *Repository) requirePostgresReplicationProtectedSetupAbsenceWithin(
	ctx context.Context, revision int64, limit int, guards []keyvalue.Condition, keys ...string,
) ([]keyvalue.Condition, error) {
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	absent := make([]keyvalue.Condition, len(keys))
	for index, row := range rows {
		if row != nil {
			return nil, invalidPostgresReplicationProtectedSetup()
		}
		absent[index] = keyvalue.Condition{Key: keys[index]}
	}
	merged, err := joinPostgresCredentialReadConditionsWithin(limit, guards, absent)
	if err != nil || len(merged)+1 > limit {
		return nil, invalidPostgresReplicationProtectedSetup()
	}
	return merged, nil
}
