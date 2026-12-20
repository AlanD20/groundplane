package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PublishPostgresReplicationSourceFiles installs the exact approved source
// files under local custody. It must compare the old HBA and keep recovery
// evidence before replacing live configuration. It must not reload the server.
type PublishPostgresReplicationSourceFiles func(context.Context, PostgresReplicationAccessFiles) (time.Time, error)

// InstallPostgresReplicationSourceAccess consumes a fresh install grant.
// Retained grants only authorize ObservePostgresReplicationProtectedAccess.
func InstallPostgresReplicationSourceAccess(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationProtectedAccess,
	files PostgresReplicationAccessFiles,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
	publish PublishPostgresReplicationSourceFiles,
	confirm ConfirmPostgresProtectedAccessFiles,
) (_ PostgresReplicationAccessObservation, resultErr error) {
	var zero PostgresReplicationAccessObservation
	intent, err := input.Scope.intent()
	now := time.Now().UTC()
	if err != nil || ctx == nil || taskRunner == nil || publish == nil || confirm == nil ||
		grant.Replay || grant.Revision <= grant.MaterialRevision || grant.MaterialRevision <= input.SlotReceiptRevision ||
		grant.AdmittedAt.Before(input.SlotReceipt.ObservedAt) || grant.AdmittedAt.After(now) ||
		!grant.AdmittedAt.Before(grant.ExpiresAt) || !now.Before(grant.ExpiresAt) ||
		grant.ExpiresAt.After(files.TLS.ExpiresAt) || grant.ExpiresAt.After(input.Scope.Attempt.Deadline) ||
		grant.MaterialEvidence.Validate() != nil || files.TLS.Validate() != nil ||
		files.AttemptID != input.Scope.Attempt.ID ||
		input.AppliedRevision != grant.Revision || input.SourceConfig != grant.SourceConfig || input.SourceConfig != files.SourceConfig ||
		input.SourceConfig.Validate() != nil || !input.InstalledAt.IsZero() || input.SlotReceipt.Intent != intent ||
		!usablePrivateStandbySlotReceipt(input.SlotReceipt) ||
		!validPostgresReplicationAddresses(input.SourceAddress, input.StandbyAddress) {
		return zero, invalidReplicationProbe()
	}
	executor, err := backingfence.New(input.Scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	ctx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	id := input.Scope.Source.Target.ContainerID
	attest := func(ctx context.Context) error {
		return attestPostgresSlotSourceWithSeed(ctx, taskRunner, input.Scope, executor.Inspect, input.SeedWorkerID)
	}
	effects := postgresReplicationSourceInstallEffects{
		attest: attest,
		preflight: func(ctx context.Context) error {
			return preflightPostgresReplicationSourceAccess(ctx, taskRunner, id, intent.Slot)
		},
		publish: func(ctx context.Context) (time.Time, error) {
			return publish(ctx, files)
		},
		createRole: func(ctx context.Context) error {
			return createPostgresReplicationRole(ctx, taskRunner, id, intent.Slot, input.Scope.Attempt.ID, grant)
		},
		confirm: confirm,
		reload: func(ctx context.Context) error {
			return reloadPostgresReplicationProtectedSource(ctx, taskRunner, id, intent.Slot, grant)
		},
		observe: func(ctx context.Context, input PostgresReplicationProtectedAccess) (PostgresReplicationAccessObservation, error) {
			return ObservePostgresReplicationProtectedAccess(ctx, taskRunner, input, confirm)
		},
	}
	return runPostgresReplicationSourceInstall(ctx, input, grant, effects)
}

type postgresReplicationSourceInstallEffects struct {
	attest     func(context.Context) error
	preflight  func(context.Context) error
	publish    func(context.Context) (time.Time, error)
	createRole func(context.Context) error
	confirm    ConfirmPostgresProtectedAccessFiles
	reload     func(context.Context) error
	observe    func(context.Context, PostgresReplicationProtectedAccess) (PostgresReplicationAccessObservation, error)
}

func runPostgresReplicationSourceInstall(ctx context.Context, input PostgresReplicationProtectedAccess,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant, effects postgresReplicationSourceInstallEffects,
) (PostgresReplicationAccessObservation, error) {
	var zero PostgresReplicationAccessObservation
	if err := effects.attest(ctx); err != nil {
		return zero, err
	}
	if err := effects.preflight(ctx); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	installedAt, err := effects.publish(ctx)
	if err != nil {
		return zero, err
	}
	if installedAt.Before(grant.AdmittedAt) || !installedAt.Before(grant.ExpiresAt) || installedAt.After(time.Now()) {
		return zero, invalidReplicationProbe()
	}
	input.InstalledAt = installedAt
	if err := effects.attest(ctx); err != nil {
		return zero, err
	}
	if err := effects.confirm(ctx, input); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := effects.createRole(ctx); err != nil {
		return zero, err
	}
	if err := effects.attest(ctx); err != nil {
		return zero, err
	}
	if err := effects.confirm(ctx, input); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	// A lost reload reply is ambiguous. Read back the source under the
	// same grant; never issue a second reload from this execution.
	reloadErr := effects.reload(ctx)
	recheck := time.NewTimer(0)
	defer recheck.Stop()
	var readErr error
	for {
		select {
		case <-ctx.Done():
			return zero, errs.WrapJoined(errs.KindRequestFailed, reloadErr, readErr, ctx.Err())
		case <-recheck.C:
		}
		proof, err := effects.observe(ctx, input)
		if err == nil {
			if proof.SourceConfig != grant.SourceConfig || proof.AppliedRevision != grant.Revision ||
				proof.ConfigLoadedAt.Before(installedAt) || !proof.ConfigLoadedAt.Before(grant.ExpiresAt) {
				return zero, invalidReplicationProbe()
			}
			return proof, nil
		}
		readErr = err
		recheck.Reset(100 * time.Millisecond)
	}
}

func preflightPostgresReplicationSourceAccess(ctx context.Context, taskRunner runner.Runner, id, role string) error {
	if !validReplicationSlot(role) {
		return invalidReplicationProbe()
	}
	sql := `SELECT NOT pg_catalog.pg_is_in_recovery() AND current_setting('ssl') = 'off'
		AND current_setting('data_directory') = '` + postgresReplicationSourcePGData + `'
		AND current_setting('config_file') = current_setting('data_directory') || '/postgresql.conf'
		AND current_setting('hba_file') = current_setting('data_directory') || '/pg_hba.conf'
		AND current_setting('ssl_ca_file') = '' AND current_setting('ssl_crl_file') = ''
		AND current_setting('ssl_crl_dir') = '' AND current_setting('ssl_passphrase_command') = ''
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = '` + role + `')
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_hba_file_rules WHERE error IS NOT NULL)`
	return requirePostgresReplicationTrue(ctx, taskRunner, id, role, sql, true)
}

func createPostgresReplicationRole(ctx context.Context, taskRunner runner.Runner, id, role, attemptID string,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) error {
	startsBefore := grant.ExpiresAt.Add(-postgresReplicationSlotStatementTimeout).UTC().Truncate(time.Microsecond)
	marker, err := postgresReplicationSourceRoleMarker(attemptID, grant.Revision, grant.SourceConfig)
	if grant.Replay || err != nil || !validReplicationSlot(role) || !time.Now().Before(startsBefore) {
		return invalidReplicationProbe()
	}
	// PostgreSQL checks the cutoff even if Docker starts this process late.
	// The DO statement commits both the role and its provenance, or neither.
	sql := `DO $groundplane$
	 BEGIN
	  IF pg_catalog.pg_is_in_recovery() OR pg_catalog.clock_timestamp() >= '` + startsBefore.Format(time.RFC3339Nano) + `'::timestamptz THEN
	   RAISE EXCEPTION 'replication role install window has closed';
	  END IF;
	  CREATE ROLE "` + role + `" WITH LOGIN REPLICATION NOSUPERUSER NOINHERIT NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD NULL;
	  COMMENT ON ROLE "` + role + `" IS '` + marker + `';
	 END;
	 $groundplane$`
	output, err := runNamedPostgresReplicationSQL(ctx, taskRunner, id, sql, false, 2*1024, role)
	clear(output)
	return err
}

func reloadPostgresReplicationSource(ctx context.Context, taskRunner runner.Runner, id string) error {
	return requirePostgresReplicationTrue(
		ctx,
		taskRunner,
		id,
		"groundplane-replication",
		"SELECT pg_catalog.pg_reload_conf()",
		false,
	)
}

func reloadPostgresReplicationProtectedSource(ctx context.Context, taskRunner runner.Runner, id, role string,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) error {
	startsBefore := grant.ExpiresAt.Add(-postgresReplicationSlotStatementTimeout).UTC().Truncate(time.Microsecond)
	if grant.Replay || !validReplicationSlot(role) || !time.Now().Before(startsBefore) {
		return invalidReplicationProbe()
	}
	sql := `SELECT pg_catalog.pg_reload_conf() WHERE pg_catalog.clock_timestamp() < '` + startsBefore.Format(
		time.RFC3339Nano,
	) + `'::timestamptz`
	return requirePostgresReplicationTrue(ctx, taskRunner, id, role, sql, false)
}

func requirePostgresReplicationTrue(
	ctx context.Context,
	taskRunner runner.Runner,
	id, role, sql string,
	readOnly bool,
) error {
	raw, err := runNamedPostgresReplicationSQL(ctx, taskRunner, id, sql, readOnly, 2*1024, role)
	defer clear(raw)
	if err != nil {
		return err
	}
	if string(raw) != "t\n" {
		return invalidReplicationProbe()
	}
	return nil
}
