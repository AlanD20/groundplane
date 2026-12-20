package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedOriginalRunningKind = "backing-change-managed-postgres-original-running"

type ManagedPostgresOriginalRunningReport struct {
	RetiredRevision     int64                          `json:"retired_revision"`
	StartRevision       int64                          `json:"start_revision"`
	Topology            change.ManagedPostgresTopology `json:"topology"`
	Evidence            workexecution.Input            `json:"evidence"`
	ServerVersion       string                         `json:"server_version"`
	PostmasterStartedAt time.Time                      `json:"postmaster_started_at"`
}

type managedOriginalRunning struct {
	Attempt    AttemptRef                           `json:"attempt"`
	Observer   workexecution.Identity               `json:"observer"`
	Process    [16]byte                             `json:"process"`
	Report     ManagedPostgresOriginalRunningReport `json:"report"`
	RecordedAt time.Time                            `json:"recorded_at"`
}

func managedOriginalRunningKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-managed-original/" + ref.AttemptID + "/running"
}

// PrepareManagedPostgresOriginalRunning records the observed new process
// generation of the original database. It releases no ownership and does
// not yet publish the topology.
func (repository *Repository) PrepareManagedPostgresOriginalRunning(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, report ManagedPostgresOriginalRunningReport, at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	scope, err := repository.ReadManagedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	at = at.UTC()
	grant, err := repository.PrepareManagedPostgresOriginalRestart(ctx, ref, revision, replacement, nil, at)
	if err != nil {
		return zero, err
	}
	key := managedOriginalRunningKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])}
	change := workqueue.Change{Conditions: append(grant.Change.Conditions, guard)}
	record := managedOriginalRunning{
		Attempt:    ref,
		Observer:   replacement,
		Process:    scope.process,
		Report:     report,
		RecordedAt: at,
	}
	if row := rows[0]; row != nil {
		saved, err := decode[managedOriginalRunning](managedOriginalRunningKind, row, key, revision)
		record.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= grant.ReplayRevision || saved != record ||
			saved.RecordedAt.After(
				at,
			) || !matchesManagedPostgresOriginalRunning(scope, grant, report, saved.RecordedAt) {
			return zero, conflict("Managed PostgreSQL original start readback differs from its first receipt")
		}
		return PreparedReceipt{Change: change, ReplayRevision: row.ModRevision}, nil
	}
	if !matchesManagedPostgresOriginalRunning(scope, grant, report, at) {
		return zero, conflict(
			"Managed PostgreSQL original running proof differs from its exact admitted process and route",
		)
	}
	raw, err := encode(managedOriginalRunningKind, record)
	if err != nil {
		return zero, err
	}
	change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return PreparedReceipt{Change: change}, nil
}

func (repository *Repository) readManagedPostgresOriginalRunning(ctx context.Context, ref AttemptRef, revision int64,
	scope ManagedPostgresOriginalRecovery, replacement workexecution.Identity, at time.Time,
) (ManagedPostgresOriginalRunningReport, int64, []keyvalue.Condition, error) {
	var zero ManagedPostgresOriginalRunningReport
	grant, err := repository.PrepareManagedPostgresOriginalRestart(ctx, ref, revision, replacement, nil, at)
	if err != nil {
		return zero, 0, nil, err
	}
	key := managedOriginalRunningKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := decode[managedOriginalRunning](managedOriginalRunningKind, rows[0], key, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision <= grant.ReplayRevision || saved.Attempt != ref ||
		!validManagedOriginalRecoveryProcess(ref, saved.Observer, saved.Process, replacement, scope.process) ||
		saved.RecordedAt.After(
			at,
		) || !matchesManagedPostgresOriginalRunning(scope, grant, saved.Report, saved.RecordedAt) {
		return zero, 0, nil, conflict("Managed PostgreSQL original recovery lost the exact serving original")
	}
	guards := append(grant.Change.Conditions, keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision})
	return saved.Report, rows[0].ModRevision, guards, nil
}

func matchesManagedPostgresOriginalRunning(
	scope ManagedPostgresOriginalRecovery,
	grant PreparedManagedPostgresOriginalRestart,
	report ManagedPostgresOriginalRunningReport,
	at time.Time,
) bool {
	topology := report.Topology
	original := scope.Original
	reference, err := topology.Reference(scope.Forward.Input.ID)
	version, versionErr := postgres16protocol.ParseServerVersion(report.ServerVersion)
	if err != nil || reference != report.Evidence || versionErr != nil || version != report.ServerVersion ||
		report.RetiredRevision != grant.Preflight.RetiredRevision || report.StartRevision != grant.ReplayRevision ||
		report.StartRevision <= report.RetiredRevision || topology.Primary.RestartPolicy != (change.RestartPolicy{Name: "no"}) ||
		topology.PrimaryEndpointID == original.PrimaryEndpointID || !topology.Primary.StartedAt.After(scope.Fenced.FinishedAt) ||
		topology.Primary.StartedAt.Before(grant.AdmittedAt) || !topology.Primary.StartedAt.Before(grant.ExpiresAt) ||
		!recordcodec.IsCanonicalUTC(report.PostmasterStartedAt) ||
		report.PostmasterStartedAt.Before(topology.Primary.StartedAt.Truncate(time.Microsecond)) ||
		report.PostmasterStartedAt.After(topology.ObservedAt) || !recordcodec.IsCanonicalUTC(at) ||
		topology.ObservedAt.After(at) || at.Sub(topology.ObservedAt) > 30*time.Second {
		return false
	}
	original.Primary.StartedAt, original.PrimaryEndpointID, original.ObservedAt =
		topology.Primary.StartedAt, topology.PrimaryEndpointID, topology.ObservedAt
	original.Primary.RestartPolicy = topology.Primary.RestartPolicy
	return original == topology
}
