package composehelper

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"time"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// PostgresRecoveryCatalogInput opens the protected Compose artifact and
// predecessor selected by the Controller. They remain local to the observer.
type PostgresRecoveryCatalogInput struct {
	VolumeRoot string
	executionplan.PostgresRecoveryCatalogTarget
	AppliedArtifact []byte
}

// ObservePostgresRecoveryCatalog reads the complete cluster catalog from the
// authorized live primary. It does not derive inventory from Attach records.
func ObservePostgresRecoveryCatalog(ctx context.Context, taskRunner runner.Runner, input PostgresRecoveryCatalogInput) (
	observation executionplan.PostgresRecoveryCatalogObservation, resultErr error,
) {
	if ctx == nil || taskRunner == nil {
		return observation, invalidPostgresRecoveryCatalog()
	}
	artifact, err := openPostgresRecoveryCatalogArtifact(input)
	if err != nil {
		return observation, err
	}
	defer clear(artifact.CanonicalYaml)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	executor, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return observation, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			observation = executionplan.PostgresRecoveryCatalogObservation{}
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	target := input.Predecessor.Target
	var proxy *backingproxy.Executor
	if input.Managed.InstallationRevision != 0 {
		proxy, err = backingproxy.New(taskRunner)
		if err != nil {
			return observation, err
		}
		defer func() {
			if err := proxy.Close(); err != nil {
				observation = executionplan.PostgresRecoveryCatalogObservation{}
				resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
			}
		}()
	}
	local := postgresRollbackAgentRunner{Runner: taskRunner}
	inspect := func() (PostgresDataIdentity, error) {
		if proxy != nil {
			if err := inspectManagedPostgresRecoveryCatalog(ctx, local, input, executor, proxy); err != nil {
				return PostgresDataIdentity{}, err
			}
		} else if _, err := readPostgresRollbackOriginalImage(ctx, local, target, artifact); err != nil {
			return PostgresDataIdentity{}, invalidPostgresRecoveryCatalog()
		}
		if err := inspectPostgresRecoveryCatalogSocket(ctx, local, target, artifact); err != nil {
			return PostgresDataIdentity{}, err
		}
		storage, err := InspectPostgresRetainedData(ctx, input.VolumeRoot, target)
		if err != nil {
			return PostgresDataIdentity{}, err
		}
		observed, err := executor.Inspect(ctx, target)
		if err != nil {
			return PostgresDataIdentity{}, err
		}
		if observed.Status != backingfence.Running || observed.ContainerID != target.ContainerID ||
			!observed.StartedAt.Equal(target.StartedAt) || (proxy != nil &&
			(backingchange.PostgresStorageIdentity(storage) != input.Managed.Topology.PrimaryStorage ||
				observed.RestartDisabled != (target.RestartPolicy.Name == "no"))) {
			return PostgresDataIdentity{}, invalidPostgresRecoveryCatalog()
		}
		return storage, nil
	}
	run := func(query string) ([]byte, error) {
		return runPostgresRecoveryCatalogQuery(ctx, local, target.ContainerID, query)
	}
	return readPostgresRecoveryCatalog(input, inspect, run, time.Now)
}

func inspectManagedPostgresRecoveryCatalog(
	ctx context.Context,
	commands runner.Runner,
	input PostgresRecoveryCatalogInput,
	engine *backingfence.Executor,
	proxy *backingproxy.Executor,
) error {
	topology, previous := input.Managed.Topology, input.Managed.Previous
	if err := InspectManagedPostgresPrimary(ctx, commands, input.VolumeRoot, topology, input.AppliedArtifact); err != nil {
		return err
	}
	topology.ObservedAt = time.Time{}
	if previous != (backingchange.ManagedPostgresTopology{}) {
		retained, err := engine.Inspect(ctx, previous.Primary)
		if err != nil {
			return err
		}
		if retained.Status != backingfence.Absent {
			if retained.Status != backingfence.Exited || !retained.Fenced() || retained.ExitCode != 0 {
				return invalidPostgresRecoveryCatalog()
			}
			route, err := proxy.ObservePostgresRollbackTopology(ctx, topology, previous, retained.FinishedAt)
			clear(route)
			return err
		}
	}
	route, err := proxy.ObserveInstalledPostgresTopology(ctx, topology)
	clear(route)
	return err
}

func openPostgresRecoveryCatalogArtifact(input PostgresRecoveryCatalogInput) (*agentpb.ComposeArtifact, error) {
	prior := input.Predecessor
	if input.PostgresRecoveryCatalogTarget.Validate(input.VolumeRoot) != nil || len(input.AppliedArtifact) == 0 ||
		len(input.AppliedArtifact) > executionplan.MaximumPlanBytes {
		return nil, invalidPostgresRecoveryCatalog()
	}
	if input.Managed.InstallationRevision != 0 {
		digest := sha256.Sum256(input.AppliedArtifact)
		if hex.EncodeToString(digest[:]) != prior.AppliedArtifactSHA256 {
			return nil, invalidPostgresRecoveryCatalog()
		}
		return executionplan.OpenNativePredecessorArtifact(prior.Target.EnvironmentID, input.AppliedArtifact)
	}
	var artifact agentpb.ComposeArtifact
	if proto.Unmarshal(input.AppliedArtifact, &artifact) != nil {
		return nil, invalidPostgresRecoveryCatalog()
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&artifact)
	defer clear(canonical)
	if err != nil || !bytes.Equal(canonical, input.AppliedArtifact) || artifact.ArtifactId != prior.AppliedArtifactID {
		return nil, invalidPostgresRecoveryCatalog()
	}
	encoded, reference, err := executionplan.CaptureBackingInstancePredecessor(
		input.PriorReference.ID,
		input.VolumeRoot,
		executionplan.BackingInstancePredecessorCapture{
			Target: prior.Target, HostID: prior.HostID, ServingRevision: prior.ServingRevision,
			ConsumerNetworkID: prior.ConsumerNetworkID, Applied: &artifact,
		},
	)
	if err != nil || reference != input.PriorReference {
		return nil, invalidPostgresRecoveryCatalog()
	}
	var captured backingchange.DirectPredecessor
	if json.Unmarshal(encoded, &captured) != nil || captured != prior {
		return nil, invalidPostgresRecoveryCatalog()
	}
	return &artifact, nil
}

func inspectPostgresRecoveryCatalogSocket(
	ctx context.Context,
	taskRunner runner.Runner,
	target backingchange.FenceTarget,
	artifact *agentpb.ComposeArtifact,
) error {
	services := artifact.GetServices()
	var primary *agentpb.ComposeService
	for _, service := range services {
		if service.GetServiceId() != target.ServiceID || service.GetComposeName() != target.ComposeName {
			continue
		}
		if primary != nil {
			return invalidPostgresRecoveryCatalog()
		}
		primary = service
	}
	if primary == nil {
		return invalidPostgresRecoveryCatalog()
	}
	sealed, err := postgres16protocol.SelectSocketVolume(artifact, primary)
	if err != nil || sealed == nil || sealed.DataVolumeID != "" && sealed.DataVolumeID != target.DataVolumeID {
		return invalidPostgresRecoveryCatalog()
	}
	observed, err := readPostgresRuntimeSocketMount(ctx, taskRunner, target, "")
	if err != nil || observed != *sealed {
		return invalidPostgresRecoveryCatalog()
	}
	return inspectPostgresReplicationSocketVolumeWithSeed(ctx, taskRunner, target, observed, "")
}

const postgresRecoveryCatalogPrimarySQL = `SELECT pg_catalog.json_build_object(
  'version', (pg_catalog.current_setting('server_version_num')::integer / 10000)::text || '.' ||
             (pg_catalog.current_setting('server_version_num')::integer % 10000)::text,
  'system_id', system_identifier::text,
  'started_at', pg_catalog.to_char(pg_catalog.pg_postmaster_start_time() AT TIME ZONE 'UTC',
                                    'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')) AS identity
FROM pg_catalog.pg_control_system()
WHERE NOT pg_catalog.pg_is_in_recovery()
  AND pg_catalog.current_setting('default_transaction_read_only') = 'off'
  AND pg_catalog.current_setting('transaction_read_only') = 'on'
  AND pg_catalog.inet_server_addr() IS NULL`

const postgresRecoveryCatalogSnapshotSQL = `WITH primary_identity AS (` + postgresRecoveryCatalogPrimarySQL + `),
db AS (
  SELECT d.oid::bigint AS oid, d.datname AS name, d.datdba::bigint AS owner, d.datistemplate AS template,
         d.datallowconn AS allows_login,
         d.datacl IS NULL AS default_acl,
         (SELECT COALESCE(pg_catalog.json_agg(pg_catalog.json_build_object(
           'grantee', a.grantee::bigint, 'grantor', a.grantor::bigint,
           'privilege', a.privilege_type, 'grantable', a.is_grantable)
           ORDER BY a.grantee, a.grantor, a.privilege_type COLLATE pg_catalog."C"), '[]'::json)
          FROM pg_catalog.aclexplode(COALESCE(d.datacl, pg_catalog.acldefault('d', d.datdba))) AS a) AS acl
  FROM pg_catalog.pg_database AS d
  ORDER BY d.oid LIMIT 4097
), roles AS (
  SELECT oid::bigint AS oid, rolname AS name, rolcanlogin AS login, rolsuper AS superuser, rolinherit AS inherits,
         rolreplication AS replication, rolcreaterole AS create_role, rolcreatedb AS create_db, rolbypassrls AS bypass_rls
  FROM pg_catalog.pg_roles
  ORDER BY oid LIMIT 4097
), members AS (
  SELECT oid::bigint AS oid, roleid::bigint AS role, member::bigint AS member, grantor::bigint AS grantor,
         admin_option AS admin, inherit_option AS inherit, set_option AS "set"
  FROM pg_catalog.pg_auth_members
  ORDER BY oid LIMIT 4097
)
SELECT pg_catalog.json_build_object(
  'primary', identity,
  'databases', (SELECT pg_catalog.json_agg(db ORDER BY oid) FROM db),
  'roles', (SELECT pg_catalog.json_agg(roles ORDER BY oid) FROM roles),
  'memberships', (SELECT COALESCE(pg_catalog.json_agg(members ORDER BY oid), '[]'::json) FROM members)
)
FROM primary_identity`

func runPostgresRecoveryCatalogQuery(ctx context.Context, taskRunner runner.Runner, id, query string) ([]byte, error) {
	const connection = "host=" + postgres16protocol.SocketDirectory + " port=5432 user=postgres dbname=postgres passfile=/dev/null"
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		CaptureLimitBytes: postgres16protocol.MaximumRecoveryCatalogBytes, Timeout: 7 * time.Second,
		Args: []string{
			"container",
			"exec",
			"--user=70:70",
			"--env=PGCONNECT_TIMEOUT=3",
			"--env=PGSERVICEFILE=/dev/null",
			"--env=PGOPTIONS=-c search_path=pg_catalog -c statement_timeout=4s -c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path=",
			id,
			"/usr/local/bin/psql",
			"--dbname=" + connection,
			"--no-password",
			"--no-psqlrc",
			"--quiet",
			"--tuples-only",
			"--no-align",
			"--set=ON_ERROR_STOP=1",
			"--command",
			"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; " + query + "; COMMIT;",
		}})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, invalidPostgresRecoveryCatalog()
	}
	return result.Stdout, nil
}

func readPostgresRecoveryCatalog(input PostgresRecoveryCatalogInput, inspect func() (PostgresDataIdentity, error),
	run func(string) ([]byte, error), now func() time.Time,
) (executionplan.PostgresRecoveryCatalogObservation, error) {
	storage, err := inspect()
	if err != nil {
		return executionplan.PostgresRecoveryCatalogObservation{}, err
	}
	if storage.Device == 0 || storage.Inode == 0 {
		return executionplan.PostgresRecoveryCatalogObservation{}, invalidPostgresRecoveryCatalog()
	}
	before, err := readPostgresRecoveryCatalogRow[postgres16protocol.RecoveryCatalogPrimary](
		run,
		postgresRecoveryCatalogPrimarySQL,
	)
	if err != nil {
		return executionplan.PostgresRecoveryCatalogObservation{}, err
	}
	if before.Validate() != nil || before.PostmasterStartedAt.After(now()) ||
		before.PostmasterStartedAt.Before(input.Predecessor.Target.StartedAt.Add(-2*time.Second)) {
		return executionplan.PostgresRecoveryCatalogObservation{}, invalidPostgresRecoveryCatalog()
	}
	catalog, err := readPostgresRecoveryCatalogRow[postgres16protocol.RecoveryCatalog](
		run,
		postgresRecoveryCatalogSnapshotSQL,
	)
	if err != nil {
		return executionplan.PostgresRecoveryCatalogObservation{}, err
	}
	if catalog.Validate() != nil || catalog.Primary != before {
		return executionplan.PostgresRecoveryCatalogObservation{}, invalidPostgresRecoveryCatalog()
	}
	after, err := readPostgresRecoveryCatalogRow[postgres16protocol.RecoveryCatalogPrimary](
		run,
		postgresRecoveryCatalogPrimarySQL,
	)
	if err != nil {
		return executionplan.PostgresRecoveryCatalogObservation{}, err
	}
	if after != before {
		return executionplan.PostgresRecoveryCatalogObservation{}, invalidPostgresRecoveryCatalog()
	}
	retained, err := inspect()
	if err != nil {
		return executionplan.PostgresRecoveryCatalogObservation{}, err
	}
	if retained != storage {
		return executionplan.PostgresRecoveryCatalogObservation{}, invalidPostgresRecoveryCatalog()
	}
	return executionplan.PostgresRecoveryCatalogObservation{Target: input.PostgresRecoveryCatalogTarget,
		Storage: backingchange.PostgresStorageIdentity(storage), Catalog: catalog}, nil
}

func readPostgresRecoveryCatalogRow[T any](run func(string) ([]byte, error), query string) (T, error) {
	var zero, row T
	raw, err := run(query)
	defer clear(raw)
	if err != nil {
		return zero, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if len(raw) >= postgres16protocol.MaximumRecoveryCatalogBytes || !utf8.Valid(raw) || decoder.Decode(&row) != nil ||
		decoder.Decode(new(json.RawMessage)) != io.EOF {
		return zero, invalidPostgresRecoveryCatalog()
	}
	return row, nil
}

func invalidPostgresRecoveryCatalog() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL recovery catalog requires the unchanged approved writable primary and a complete catalog",
	)
}
