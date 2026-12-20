package backingchange

import (
	"context"
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresOriginalRecoveryRunningKind = "postgres-interrupted-restore-original-running"

func postgresOriginalRecoveryRunningKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-original-recovery/" + ref.AttemptID + "/original-running"
}

// PostgresOriginalRunningReport binds fresh stable endpoint and SQL primary
// observation to the exact restarted original. Neither receipt nor replay
// conveys permission to perform another Start.
type PostgresOriginalRunningReport struct {
	RetiredRevision     int64                                        `json:"retired_revision"`
	StartRevision       int64                                        `json:"start_revision"`
	Original            executionplan.PostgresRollbackStartedRuntime `json:"original"`
	StableAlias         string                                       `json:"stable_alias"`
	NetworkName         string                                       `json:"network_name"`
	ServerVersion       string                                       `json:"server_version"`
	PostmasterStartedAt time.Time                                    `json:"postmaster_started_at"`
	ObservedAt          time.Time                                    `json:"observed_at"`
	CandidateAbsent     bool                                         `json:"candidate_absent"`
	Primary             bool                                         `json:"primary"`
	RestartDisabled     bool                                         `json:"restart_disabled"`
}

type storedPostgresOriginalRunning struct {
	Attempt         AttemptRef                    `json:"attempt"`
	Observer        workexecution.Identity        `json:"observer"`
	ObserverProcess [16]byte                      `json:"observer_process"`
	Plan            workexecution.Input           `json:"plan"`
	Report          PostgresOriginalRunningReport `json:"report"`
	RecordedAt      time.Time                     `json:"recorded_at"`
}

// PrepareInterruptedPostgresOriginalRunning records readback of the scoped
// original restart as a separate observation. It preserves all task locks.
func (repository *Repository) PrepareInterruptedPostgresOriginalRunning(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	report PostgresOriginalRunningReport,
	at time.Time,
) (PreparedPostgresOriginalRecoveryInspection, error) {
	var zero PreparedPostgresOriginalRecoveryInspection
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	grant, grantRevision, guards, err := repository.readOriginalRecoveryRestart(ctx, ref, revision, scope)
	if err != nil {
		return zero, err
	}
	if !matchesOriginalRecoveryRunning(scope, grant, grantRevision, report, at) {
		return zero, conflict("PostgreSQL original serving readback differs from its single exact restart grant")
	}
	key := postgresOriginalRecoveryRunningKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := storedPostgresOriginalRunning{Attempt: ref, Observer: replacement, ObserverProcess: scope.process,
		Plan: scope.Forward.Input, Report: report, RecordedAt: at.UTC()}
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresOriginalRunning](postgresOriginalRecoveryRunningKind, row, key, revision)
		expected.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= grantRevision || saved != expected ||
			at.Before(
				saved.RecordedAt,
			) || !matchesOriginalRecoveryRunning(scope, grant, grantRevision, report, saved.RecordedAt) ||
			saved.RecordedAt.Sub(report.ObservedAt) > postgresRollbackPreflightAge {
			return zero, conflict("PostgreSQL original running replay differs from the accepted readback")
		}
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision})
		return PreparedPostgresOriginalRecoveryInspection{
			Change:         workqueue.Change{Conditions: guards},
			ReplayRevision: row.ModRevision,
		}, nil
	}
	if at.Sub(report.ObservedAt) > postgresRollbackPreflightAge {
		return zero, conflict("PostgreSQL original running publication requires fresh serving readiness")
	}
	raw, err := encode(postgresOriginalRecoveryRunningKind, expected)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresOriginalRecoveryInspection{
		Change: workqueue.Change{Conditions: append(guards, keyvalue.Condition{Key: key}),
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
	}, nil
}

func (repository *Repository) readOriginalRecoveryRestart(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresOriginalRecoveryScope,
) (storedPostgresOriginalRestart, int64, []keyvalue.Condition, error) {
	var zero storedPostgresOriginalRestart
	retired, retiredRevision, proof, guards, err := repository.readOriginalRecoveryRetired(ctx, ref, revision, scope)
	if err != nil {
		return zero, 0, nil, err
	}
	key := postgresOriginalRecoveryRestartKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := openOriginalRecoveryRestart(rows[0], key, revision, scope, retired, retiredRevision, proof)
	if err != nil {
		return zero, 0, nil, err
	}
	return saved, rows[0].ModRevision, append(
		guards,
		keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision},
	), nil
}

func matchesOriginalRecoveryRunning(scope InterruptedPostgresOriginalRecoveryScope, grant storedPostgresOriginalRestart,
	grantRevision int64, report PostgresOriginalRunningReport, at time.Time,
) bool {
	original := report.Original
	network, networkErr := networkname.New(scope.Original.ConsumerNetworkID)
	addr, addrErr := netip.ParseAddr(original.Address)
	version, versionErr := postgres16protocol.ParseServerVersion(report.ServerVersion)
	return report.RetiredRevision == grant.Request.RetiredRevision && report.StartRevision == grantRevision &&
		report.CandidateAbsent && report.Primary && report.RestartDisabled &&
		original.ContainerID == scope.Original.Target.ContainerID && original.LocalImageID == scope.Original.Target.ImageID &&
		original.ArtifactSHA256 == scope.Original.AppliedArtifactSHA256 && original.Storage == scope.FencedOriginal.Storage &&
		recordcodec.ValidSHA256(original.NetworkID) && strings.TrimLeft(original.NetworkID, "0") != "" &&
		recordcodec.ValidSHA256(original.EndpointID) && strings.TrimLeft(original.EndpointID, "0") != "" &&
		networkErr == nil && report.NetworkName == network && report.StableAlias == backingendpoint.New(scope.Plan.Service) &&
		addrErr == nil && addr.IsGlobalUnicast() && !addr.Is4In6() && addr.Zone() == "" && addr.String() == original.Address &&
		versionErr == nil && version == report.ServerVersion && recordcodec.IsCanonicalUTC(original.StartedAt) &&
		original.StartedAt.After(scope.FencedOriginal.FinishedAt) && !original.StartedAt.Before(grant.RecordedAt) &&
		!original.StartedAt.After(grant.ExpiresAt) &&
		recordcodec.IsCanonicalUTC(
			report.PostmasterStartedAt,
		) && !report.PostmasterStartedAt.Before(original.StartedAt.Truncate(time.Microsecond)) &&
		recordcodec.IsCanonicalUTC(report.ObservedAt) && !report.ObservedAt.Before(original.StartedAt) &&
		!report.ObservedAt.Before(
			report.PostmasterStartedAt,
		) && !report.ObservedAt.After(at) && recordcodec.IsCanonicalUTC(at.UTC())
}
