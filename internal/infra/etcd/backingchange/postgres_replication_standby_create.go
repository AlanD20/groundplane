package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationStandbyCreateKind  = "backing-change-postgres-replication-standby-create"
	postgresReplicationStandbyCreatedKind = "backing-change-postgres-replication-standby-created"
)

type storedPostgresReplicationStandbyCreate struct {
	Attempt                 AttemptRef                                       `json:"attempt"`
	VerifyCandidateRevision int64                                            `json:"verify_candidate_revision"`
	Preflight               change.PostgresReplicationStandbyCreatePreflight `json:"preflight"`
	RecordedAt              time.Time                                        `json:"recorded_at"`
	ExpiresAt               time.Time                                        `json:"expires_at"`
}

type PreparedPostgresReplicationStandbyCreate struct {
	Change         workqueue.Change
	Basis          PostgresReplicationProtectedSetupBasis
	Preflight      change.PostgresReplicationStandbyCreatePreflight
	RecordedAt     time.Time
	ExpiresAt      time.Time
	ReplayRevision int64
	source         PostgresReplicationProtectedSourceObservation
}

type storedPostgresReplicationStandbyCreated struct {
	Attempt                 AttemptRef                                          `json:"attempt"`
	VerifyCandidateRevision int64                                               `json:"verify_candidate_revision"`
	Observation             change.PostgresReplicationStandbyCreatedObservation `json:"observation"`
	RecordedAt              time.Time                                           `json:"recorded_at"`
}

type PreparedPostgresReplicationStandbyCreated struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationStandbyCreatedObservation
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
	create         PreparedPostgresReplicationStandbyCreate
}

func postgresReplicationStandbyCreateKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-create"
}

func postgresReplicationStandbyCreatedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-created"
}

// PreparePostgresReplicationStandbyCreate grants the private access bind
// and stopped container Create. Reopening permits observation only.
func (repository *Repository) PreparePostgresReplicationStandbyCreate(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	preflight *change.PostgresReplicationStandbyCreatePreflight,
	at time.Time,
) (PreparedPostgresReplicationStandbyCreate, error) {
	var zero PreparedPostgresReplicationStandbyCreate
	source, err := repository.PreparePostgresReplicationProtectedSourceReceipt(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationStandbyCreateKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	guards, err := postgresReplicationStandbyGuards(source.Change.Conditions, key, row)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationStandbyCreate{
		Change: workqueue.Change{Conditions: guards},
		Basis:  source.install.Basis,
		source: source.Observation,
	}
	if row != nil {
		saved, err := decode[storedPostgresReplicationStandbyCreate](
			postgresReplicationStandbyCreateKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= source.ReplayRevision ||
			saved.Attempt != ref || saved.VerifyCandidateRevision != verifyCandidateRevision || saved.RecordedAt.After(at) ||
			!saved.ExpiresAt.Equal(
				postgresReplicationStandbyCreateExpiry(saved.RecordedAt, source.install.workBefore),
			) ||
			!saved.RecordedAt.Before(
				saved.ExpiresAt,
			) || !validPostgresReplicationStandbyCreatePreflight(ref, saved.Preflight, source, saved.RecordedAt) ||
			preflight != nil && *preflight != saved.Preflight {
			return zero, invalidPostgresReplicationProtectedSetup()
		}
		prepared.Preflight, prepared.RecordedAt, prepared.ExpiresAt, prepared.ReplayRevision = saved.Preflight, saved.RecordedAt, saved.ExpiresAt, row.ModRevision
		return prepared, nil
	}
	expires := postgresReplicationStandbyCreateExpiry(at, source.install.workBefore)
	if preflight == nil || !at.Before(expires) ||
		!validPostgresReplicationStandbyCreatePreflight(ref, *preflight, source, at) {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	prepared.Change.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsence(
		ctx,
		revision,
		guards,
		postgresReplicationStandbyCreatedKey(
			ref.WorkID,
		),
		postgresReplicationStandbyLaunchKey(ref.WorkID),
		postgresReplicationStandbyObservationKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationStandbyCreateKind, storedPostgresReplicationStandbyCreate{
		Attempt: ref, VerifyCandidateRevision: verifyCandidateRevision, Preflight: *preflight, RecordedAt: at, ExpiresAt: expires,
	})
	if err != nil {
		return zero, err
	}
	prepared.Preflight, prepared.RecordedAt, prepared.ExpiresAt = *preflight, at, expires
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}

// PreparePostgresReplicationStandbyCreated records the exact never-started
// result of the consumed Create and serves as the only standby preparation.
func (repository *Repository) PreparePostgresReplicationStandbyCreated(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	report *change.PostgresReplicationStandbyCreatedObservation,
	at time.Time,
) (PreparedPostgresReplicationStandbyCreated, error) {
	var zero PreparedPostgresReplicationStandbyCreated
	grant, err := repository.PreparePostgresReplicationStandbyCreate(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationStandbyCreatedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	guards, err := postgresReplicationStandbyGuards(grant.Change.Conditions, key, row)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationStandbyCreated{Change: workqueue.Change{Conditions: guards}, create: grant}
	if row != nil {
		saved, err := decode[storedPostgresReplicationStandbyCreated](
			postgresReplicationStandbyCreatedKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= grant.ReplayRevision || saved.Attempt != ref ||
			saved.VerifyCandidateRevision != verifyCandidateRevision || saved.RecordedAt.After(at) ||
			!validPostgresReplicationStandbyCreated(saved.Observation, grant, saved.RecordedAt) ||
			report != nil && *report != saved.Observation {
			return zero, invalidPostgresReplicationProtectedSetup()
		}
		prepared.Observation, prepared.RecordedAt, prepared.ReplayRevision = saved.Observation, saved.RecordedAt, row.ModRevision
		prepared.Evidence = evidence(row.Value, grant.Basis.Plan)
		return prepared, nil
	}
	if report == nil || !validPostgresReplicationStandbyCreated(*report, grant, at) {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	prepared.Change.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsence(ctx, revision, guards,
		postgresReplicationStandbyLaunchKey(ref.WorkID), postgresReplicationStandbyObservationKey(ref.WorkID))
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationStandbyCreatedKind, storedPostgresReplicationStandbyCreated{
		Attempt: ref, VerifyCandidateRevision: verifyCandidateRevision, Observation: *report, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	prepared.Observation, prepared.RecordedAt, prepared.Evidence = *report, at, evidence(raw, grant.Basis.Plan)
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}

func postgresReplicationStandbyCreateExpiry(at, cutoff time.Time) time.Time {
	expires := at.Add(change.PostgresReplicationStandbyCreateWindow)
	if cutoff.Before(expires) {
		return cutoff
	}
	return expires
}

func validPostgresReplicationStandbyCreatePreflight(
	ref AttemptRef,
	preflight change.PostgresReplicationStandbyCreatePreflight,
	source PreparedPostgresReplicationProtectedSourceReceipt,
	at time.Time,
) bool {
	setup, placement := source.install.Basis, preflight.Placement
	seed := setup.Seed
	access := placement.AccessStorage
	return preflight.MaterialRevision == source.install.MaterialRevision &&
		preflight.MaterialEvidence == source.install.MaterialEvidence &&
		preflight.SourceReceiptRevision == source.ReplayRevision &&
		preflight.SourceReceiptEvidence == source.Evidence &&
		preflight.NameVacant &&
		preflight.AccessVolumeVacant &&
		freshPostgresReplicationStandbyObservation(preflight.ObservedAt, source.RecordedAt, at) &&
		placement.Validate(ref.AttemptID) == nil &&
		placement.ImageReference == setup.Review.CandidateImage &&
		placement.NetworkID == setup.Attached.Created.NetworkID &&
		placement.Address == setup.Bridge.StandbyAddress &&
		placement.StageVolume == seed.Launch.StageVolume &&
		placement.StageStorage == seed.Launch.StageStorage &&
		placement.DataStorage == seed.Data &&
		placement.ManifestSHA256 == seed.ManifestSHA256 &&
		access != setup.Source.Storage &&
		placement.StandbyConfig == source.install.Materials.StandbyConfig
}

func validPostgresReplicationStandbyCreated(report change.PostgresReplicationStandbyCreatedObservation,
	grant PreparedPostgresReplicationStandbyCreate, at time.Time,
) bool {
	return report.GrantRevision == grant.ReplayRevision && report.Placement == grant.Preflight.Placement &&
		report.CreatedOnly &&
		validPostgresReplicationProtectedSetupDigest(report.ContainerID) &&
		report.ContainerID != grant.Basis.Source.Target.ContainerID &&
		report.ContainerID != grant.Basis.Seed.Launch.HelperContainerID &&
		backupruntime.ValidBackupRuntimeInstant(report.CreatedAt) &&
		report.CreatedAt.After(grant.RecordedAt) &&
		report.CreatedAt.Before(grant.ExpiresAt) &&
		freshPostgresReplicationStandbyObservation(report.ObservedAt, report.CreatedAt, at)
}
