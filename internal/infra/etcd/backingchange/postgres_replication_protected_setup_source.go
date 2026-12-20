package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationProtectedSourceInstallKind   = "backing-change-postgres-replication-protected-source-install"
	postgresReplicationProtectedSourceReceiptKind   = "backing-change-postgres-replication-protected-source-receipt"
	PostgresReplicationProtectedSourceInstallWindow = change.PostgresReplicationProtectedSourceInstallWindow
)

type storedPostgresReplicationProtectedSourceInstall struct {
	Attempt                 AttemptRef          `json:"attempt"`
	VerifyCandidateRevision int64               `json:"verify_candidate_revision"`
	MaterialRevision        int64               `json:"material_revision"`
	Materials               workexecution.Input `json:"materials"`
	RecordedAt              time.Time           `json:"recorded_at"`
	ExpiresAt               time.Time           `json:"expires_at"`
}

type PostgresReplicationProtectedSourceInstallRequest = change.PostgresReplicationProtectedSourceInstallRequest

type PreparedPostgresReplicationProtectedSourceInstall struct {
	Change           workqueue.Change
	Basis            PostgresReplicationProtectedSetupBasis
	Materials        PostgresReplicationProtectedMaterials
	MaterialEvidence workexecution.Input
	MaterialRevision int64
	RecordedAt       time.Time
	ExpiresAt        time.Time
	ReplayRevision   int64
	Evidence         workexecution.Input
	workBefore       time.Time
}

type PostgresReplicationProtectedSourceObservation = change.PostgresReplicationProtectedSourceObservation

type storedPostgresReplicationProtectedSourceReceipt struct {
	Attempt                 AttemptRef                                    `json:"attempt"`
	VerifyCandidateRevision int64                                         `json:"verify_candidate_revision"`
	Observation             PostgresReplicationProtectedSourceObservation `json:"observation"`
	RecordedAt              time.Time                                     `json:"recorded_at"`
}

type PreparedPostgresReplicationProtectedSourceReceipt struct {
	Change         workqueue.Change
	Observation    PostgresReplicationProtectedSourceObservation
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
	install        PreparedPostgresReplicationProtectedSourceInstall
}

func postgresReplicationProtectedSourceInstallKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-install"
}

func postgresReplicationProtectedSourceReceiptKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-receipt"
}

// PreparePostgresReplicationProtectedSourceInstall grants one attempt-scoped
// installation and reload. An existing grant permits observation only.
func (repository *Repository) PreparePostgresReplicationProtectedSourceInstall(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *PostgresReplicationProtectedSourceInstallRequest,
	at time.Time,
) (PreparedPostgresReplicationProtectedSourceInstall, error) {
	var zero PreparedPostgresReplicationProtectedSourceInstall
	material, err := repository.PreparePostgresReplicationProtectedMaterials(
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
	return repository.preparePostgresReplicationProtectedSourceInstall(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		material,
		request,
		at,
	)
}

func (repository *Repository) preparePostgresReplicationProtectedSourceInstall(
	ctx context.Context,
	ref AttemptRef,
	revision,
	verifyCandidateRevision int64,
	material PreparedPostgresReplicationProtectedMaterials,
	request *PostgresReplicationProtectedSourceInstallRequest,
	at time.Time,
) (PreparedPostgresReplicationProtectedSourceInstall, error) {
	var zero PreparedPostgresReplicationProtectedSourceInstall
	if request != nil &&
		(request.MaterialRevision != material.ReplayRevision || request.MaterialEvidence != material.Evidence) {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	key := postgresReplicationProtectedSourceInstallKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	guards, err := postgresReplicationStandbyGuards(material.Change.Conditions, key, row)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationProtectedSourceInstall{Basis: material.Basis, Materials: material.Materials,
		MaterialEvidence: material.Evidence, MaterialRevision: material.ReplayRevision, Change: workqueue.Change{Conditions: guards},
		workBefore: material.installBefore}
	expiry := func(recorded time.Time) time.Time {
		expires := recorded.Add(PostgresReplicationProtectedSourceInstallWindow)
		if cutoff := material.installBefore; cutoff.Before(expires) {
			return cutoff
		}
		return expires
	}
	if row != nil {
		saved, err := decode[storedPostgresReplicationProtectedSourceInstall](
			postgresReplicationProtectedSourceInstallKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= material.ReplayRevision ||
			saved.Attempt != ref || saved.VerifyCandidateRevision != verifyCandidateRevision ||
			saved.MaterialRevision != material.ReplayRevision || saved.Materials != material.Evidence ||
			!backupruntime.ValidBackupRuntimeInstant(
				saved.RecordedAt,
			) || saved.RecordedAt.Before(material.RecordedAt) ||
			saved.RecordedAt.After(
				at,
			) || !saved.ExpiresAt.Equal(expiry(saved.RecordedAt)) || !saved.RecordedAt.Before(saved.ExpiresAt) {
			return zero, invalidPostgresReplicationProtectedSetup()
		}
		prepared.RecordedAt, prepared.ExpiresAt, prepared.ReplayRevision = saved.RecordedAt, saved.ExpiresAt, row.ModRevision
		prepared.Evidence = evidence(row.Value, material.Basis.Plan)
		return prepared, nil
	}
	expires := expiry(at)
	if request == nil || !backupruntime.ValidBackupRuntimeInstant(at) || at.Before(material.RecordedAt) ||
		!at.Before(expires) {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	prepared.Change.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsence(
		ctx,
		revision,
		guards,
		postgresReplicationProtectedSourceReceiptKey(ref.WorkID),
		postgresReplicationStandbyCreateKey(ref.WorkID),
		postgresReplicationStandbyCreatedKey(
			ref.WorkID,
		),
		postgresReplicationStandbyLaunchKey(ref.WorkID),
		postgresReplicationStandbyObservationKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationProtectedSourceInstallKind, storedPostgresReplicationProtectedSourceInstall{
		Attempt: ref, VerifyCandidateRevision: verifyCandidateRevision, MaterialRevision: material.ReplayRevision,
		Materials: material.Evidence, RecordedAt: at, ExpiresAt: expires,
	})
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.RecordedAt, prepared.ExpiresAt = at, expires
	prepared.Evidence = evidence(raw, material.Basis.Plan)
	return prepared, nil
}

// PreparePostgresReplicationProtectedSourceReceipt joins file and reload
// readback to the consumed install. A nil report only looks up exact evidence.
func (repository *Repository) PreparePostgresReplicationProtectedSourceReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	report *PostgresReplicationProtectedSourceObservation,
	at time.Time,
) (PreparedPostgresReplicationProtectedSourceReceipt, error) {
	var zero PreparedPostgresReplicationProtectedSourceReceipt
	grant, err := repository.PreparePostgresReplicationProtectedSourceInstall(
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
	return repository.preparePostgresReplicationProtectedSourceReceipt(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		grant,
		report,
		at,
		false,
	)
}

func (repository *Repository) preparePostgresReplicationProtectedSourceReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision,
	verifyCandidateRevision int64,
	grant PreparedPostgresReplicationProtectedSourceInstall,
	report *PostgresReplicationProtectedSourceObservation,
	at time.Time,
	allowAbsent bool,
) (PreparedPostgresReplicationProtectedSourceReceipt, error) {
	var zero PreparedPostgresReplicationProtectedSourceReceipt
	key := postgresReplicationProtectedSourceReceiptKey(ref.WorkID)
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
	prepared := PreparedPostgresReplicationProtectedSourceReceipt{
		Change:  workqueue.Change{Conditions: guards},
		install: grant,
	}
	if row != nil {
		saved, err := decode[storedPostgresReplicationProtectedSourceReceipt](
			postgresReplicationProtectedSourceReceiptKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= grant.ReplayRevision || saved.Attempt != ref ||
			saved.VerifyCandidateRevision != verifyCandidateRevision || saved.RecordedAt.After(at) ||
			!validPostgresReplicationProtectedSourceObservation(saved.Observation, grant, saved.RecordedAt) ||
			report != nil && *report != saved.Observation {
			return zero, invalidPostgresReplicationProtectedSetup()
		}
		prepared.Observation, prepared.RecordedAt, prepared.ReplayRevision = saved.Observation, saved.RecordedAt, row.ModRevision
		prepared.Evidence = evidence(row.Value, grant.Basis.Plan)
		return prepared, nil
	}
	if report == nil && allowAbsent {
		return prepared, nil
	}
	if report == nil || !validPostgresReplicationProtectedSourceObservation(*report, grant, at) {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	prepared.Change.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsence(ctx, revision, guards,
		postgresReplicationStandbyCreateKey(ref.WorkID), postgresReplicationStandbyCreatedKey(ref.WorkID),
		postgresReplicationStandbyLaunchKey(ref.WorkID), postgresReplicationStandbyObservationKey(ref.WorkID))
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationProtectedSourceReceiptKind, storedPostgresReplicationProtectedSourceReceipt{
		Attempt: ref, VerifyCandidateRevision: verifyCandidateRevision, Observation: *report, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.Observation, prepared.RecordedAt, prepared.Evidence = *report, at, evidence(raw, grant.Basis.Plan)
	return prepared, nil
}

func validPostgresReplicationProtectedSourceObservation(report PostgresReplicationProtectedSourceObservation,
	grant PreparedPostgresReplicationProtectedSourceInstall, at time.Time,
) bool {
	slot := grant.Basis.SlotReceipt
	if report.AdmissionRevision != grant.ReplayRevision || report.SourceConfig != grant.Materials.SourceConfig ||
		report.MaterialEvidence != grant.MaterialEvidence || report.Role != slot.Intent.Slot || report.Source.Validate() != nil ||
		report.Source.SystemID != slot.Source.SystemID || report.Source.Timeline != slot.Source.Timeline ||
		!backupruntime.ValidBackupRuntimeInstant(report.InstalledAt) || report.InstalledAt.Before(grant.RecordedAt) ||
		!backupruntime.ValidBackupRuntimeInstant(
			report.ConfigLoadedAt,
		) || report.ConfigLoadedAt.Before(report.InstalledAt) ||
		!report.ConfigLoadedAt.Before(
			grant.ExpiresAt,
		) || !freshPostgresReplicationStandbyObservation(report.ObservedAt, report.ConfigLoadedAt, at) {
		return false
	}
	minimum, _ := postgres16protocol.ParseWALLSN(slot.Source.FlushLSN)
	observed, _ := postgres16protocol.ParseWALLSN(report.Source.FlushLSN)
	return observed >= minimum
}
