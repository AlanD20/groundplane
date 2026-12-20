package backingchange

import (
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (scope *InterruptedPostgresReplicationStandby) openInterruptedStandbyCreate(ref AttemptRef, revision int64,
	row *keyvalue.KeyValue, deadline, at time.Time,
) (PreparedPostgresReplicationStandbyCreate, error) {
	var zero PreparedPostgresReplicationStandbyCreate
	source := scope.sourceReceipt
	saved, err := decode[storedPostgresReplicationStandbyCreate](
		postgresReplicationStandbyCreateKind,
		row,
		row.Key,
		revision,
	)
	if err != nil || saved.Attempt != ref || saved.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
		!interruptedStandbyHistoricalTime(saved.RecordedAt, source.RecordedAt, deadline, at) ||
		!saved.ExpiresAt.Equal(postgresReplicationStandbyCreateExpiry(saved.RecordedAt, source.install.workBefore)) ||
		!saved.RecordedAt.Before(saved.ExpiresAt) || at.Before(saved.ExpiresAt) ||
		!validPostgresReplicationStandbyCreatePreflight(ref, saved.Preflight, source, saved.RecordedAt) {
		return zero, invalidPostgresReplicationInterruptedStandby()
	}
	scope.Create = change.PostgresReplicationStandbyCreateGrant{
		Preflight: saved.Preflight, Revision: row.ModRevision, AdmittedAt: saved.RecordedAt, ExpiresAt: saved.ExpiresAt, Replay: true,
	}
	scope.CreateEvidence = evidence(row.Value, scope.Cutover.Plan)
	return PreparedPostgresReplicationStandbyCreate{
		Basis: source.install.Basis, Preflight: saved.Preflight, RecordedAt: saved.RecordedAt,
		ExpiresAt: saved.ExpiresAt, ReplayRevision: row.ModRevision, source: source.Observation,
	}, nil
}

func (scope *InterruptedPostgresReplicationStandby) openInterruptedStandbyCreated(ref AttemptRef, revision int64,
	grant PreparedPostgresReplicationStandbyCreate, row *keyvalue.KeyValue, deadline, at time.Time,
) (PreparedPostgresReplicationStandbyPreparation, error) {
	var zero PreparedPostgresReplicationStandbyPreparation
	saved, err := decode[storedPostgresReplicationStandbyCreated](
		postgresReplicationStandbyCreatedKind,
		row,
		row.Key,
		revision,
	)
	if err != nil || saved.Attempt != ref || saved.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
		!interruptedStandbyHistoricalTime(saved.RecordedAt, grant.RecordedAt, deadline, at) ||
		!validPostgresReplicationStandbyCreated(saved.Observation, grant, saved.RecordedAt) {
		return zero, invalidPostgresReplicationInterruptedStandby()
	}
	scope.Created, scope.CreatedRevision, scope.CreatedRecordedAt = saved.Observation, row.ModRevision, saved.RecordedAt
	scope.CreatedEvidence = evidence(row.Value, scope.Cutover.Plan)
	prepared, err := projectPostgresReplicationStandbyPreparation(PreparedPostgresReplicationStandbyCreated{
		Observation: scope.Created, Evidence: scope.CreatedEvidence, ReplayRevision: row.ModRevision, RecordedAt: saved.RecordedAt,
		create: grant,
	})
	if err != nil {
		return zero, err
	}
	scope.Preparation = prepared.Preparation
	return prepared, nil
}

func (scope *InterruptedPostgresReplicationStandby) openInterruptedStandbyLaunch(ref AttemptRef, revision int64,
	preparation PreparedPostgresReplicationStandbyPreparation, row *keyvalue.KeyValue, deadline, at time.Time,
) (PreparedPostgresReplicationStandbyLaunch, error) {
	var zero PreparedPostgresReplicationStandbyLaunch
	saved, err := decode[storedPostgresReplicationStandbyLaunch](
		postgresReplicationStandbyLaunchKind,
		row,
		row.Key,
		revision,
	)
	expires := minPostgresReplicationBridgeDeadline(
		deadline,
		saved.RecordedAt.Add(change.PostgresReplicationStandbyDispatchWindow),
	)
	if err != nil || saved.Attempt != ref || saved.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
		!interruptedStandbyHistoricalTime(
			saved.RecordedAt,
			preparation.RecordedAt,
			deadline,
			at,
		) || at.Before(expires) ||
		!validPostgresReplicationStandbyLaunch(saved.Launch, preparation, saved.RecordedAt) {
		return zero, invalidPostgresReplicationInterruptedStandby()
	}
	scope.Launch, scope.LaunchRevision, scope.LaunchRecordedAt = saved.Launch, row.ModRevision, saved.RecordedAt
	scope.LaunchExpiresAt, scope.LaunchEvidence = expires, evidence(row.Value, scope.Cutover.Plan)
	return PreparedPostgresReplicationStandbyLaunch{
		Launch: saved.Launch, RecordedAt: saved.RecordedAt, ReplayRevision: row.ModRevision, Plan: scope.Cutover.Plan,
		SourceEndpoint: preparation.Preparation.SourceEndpointID, SourceFloor: preparation.SourceFloor, preparation: preparation,
	}, nil
}

func (scope *InterruptedPostgresReplicationStandby) openInterruptedStandbyStartup(ref AttemptRef, revision int64,
	launch PreparedPostgresReplicationStandbyLaunch, row *keyvalue.KeyValue, deadline, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationStandbyObservation](
		postgresReplicationStandbyObservationKind,
		row,
		row.Key,
		revision,
	)
	if err != nil || saved.Attempt != ref || saved.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
		!interruptedStandbyHistoricalTime(saved.RecordedAt, launch.RecordedAt, deadline, at) ||
		!saved.Observation.StartedAt.Before(scope.LaunchExpiresAt) ||
		!validPostgresReplicationStandbyObservation(saved.Observation, launch, saved.RecordedAt) {
		return invalidPostgresReplicationInterruptedStandby()
	}
	scope.Startup, scope.StartupRevision, scope.StartupRecordedAt = saved.Observation, row.ModRevision, saved.RecordedAt
	scope.StartupEvidence = evidence(row.Value, scope.Cutover.Plan)
	return nil
}
