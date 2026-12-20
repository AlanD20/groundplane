package backingaccess

import (
	"context"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/jackc/pgx/v5/pgconn"
)

const postgresRestoreProbeTimeout = 5 * time.Second
const postgresRestoreProbePort = 5432

// PostgresRestoreAccessObservation identifies successful read-only SCRAM
// checks for the exact replacement and approved credential review. The digest
// covers the complete checked role/database matrix and no secret values.
type PostgresRestoreAccessObservation struct {
	Serving      executionplan.PostgresServingObservation
	Review       workexecution.Input
	ChecksSHA256 string
	CheckCount   int
}

type PostgresRestoreObserver func(context.Context) (executionplan.PostgresServingObservation, error)

// ObservePostgresRestoreAccess checks the exact candidate endpoint. The
// caller supplies its independent Docker observation and a protected
// VerifyServing credential source. This operation grants no host effects.
func ObservePostgresRestoreAccess(ctx context.Context, expected executionplan.PostgresServingObservation,
	reviewRef workexecution.Input, review postgrescandidateaccess.Review, observe PostgresRestoreObserver,
	use postgrescandidateaccess.UseCredential,
) (PostgresRestoreAccessObservation, error) {
	return observePostgresRestoreAccess(ctx, expected, reviewRef, review, observe, use, queryPostgresRestoreAccess)
}

// ObserveManagedPostgresRestoreAccess connects to the private stable proxy
// listener. SQL must still identify the exact replacement behind that proxy.
func ObserveManagedPostgresRestoreAccess(
	ctx context.Context,
	listener netip.Addr,
	expected executionplan.PostgresServingObservation,
	reviewRef workexecution.Input,
	review postgrescandidateaccess.Review,
	observe PostgresRestoreObserver,
	use postgrescandidateaccess.UseCredential,
) (PostgresRestoreAccessObservation, error) {
	if !listener.Is4() || !listener.IsPrivate() || listener.String() == expected.Candidate.Address {
		return PostgresRestoreAccessObservation{}, invalidPostgresRestoreAccess()
	}
	return observePostgresRestoreAccess(
		ctx,
		expected,
		reviewRef,
		review,
		observe,
		use,
		func(ctx context.Context, expected executionplan.PostgresServingObservation, check postgrescandidateaccess.ServingTarget, password []byte) error {
			return queryPostgresRestoreAccessAt(ctx, listener, expected, check, password)
		},
	)
}

type postgresRestoreQuery func(context.Context, executionplan.PostgresServingObservation, postgrescandidateaccess.ServingTarget, []byte) error

func observePostgresRestoreAccess(ctx context.Context, expected executionplan.PostgresServingObservation,
	reviewRef workexecution.Input, review postgrescandidateaccess.Review, observe PostgresRestoreObserver,
	use postgrescandidateaccess.UseCredential, query postgresRestoreQuery,
) (PostgresRestoreAccessObservation, error) {
	var zero PostgresRestoreAccessObservation
	if ctx == nil || observe == nil || expected.Validate() != nil ||
		len(review.Credentials) > 0 && use == nil {
		return zero, invalidPostgresRestoreAccess()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidPostgresRestoreAccess()
	}
	sealed, err := postgrescandidateaccess.CaptureReview(reviewRef.ID, review)
	if err != nil || sealed != reviewRef {
		return zero, invalidPostgresRestoreAccess()
	}
	before, err := observe(ctx)
	if err != nil || !samePostgresRestoreEndpoint(expected, before) {
		return zero, invalidPostgresRestoreAccess()
	}
	byAttach := make(map[string]string, len(review.Credentials))
	for _, credential := range review.Credentials {
		byAttach[credential.Generation.AttachID] = credential.Database
	}
	checks := make([]postgrescandidateaccess.ServingTarget, 0, len(review.Credentials))
	for _, credential := range review.Credentials {
		count := 0
		complete := false
		err := use(ctx, credential.Generation, func(password []byte) error {
			count++
			if count != 1 || !postgrescandidateaccess.ValidGeneratedPassword(password) {
				return invalidPostgresRestoreAccess()
			}
			databases := []string{credential.Database}
			for _, grant := range credential.GrantAttachIDs {
				databases = append(databases, byAttach[grant])
			}
			for _, database := range databases {
				check := postgrescandidateaccess.ServingTarget{
					Generation: credential.Generation,
					Role:       credential.Role,
					Database:   database,
				}
				if err := query(ctx, expected, check, password); err != nil {
					return invalidPostgresRestoreAccess()
				}
				checks = append(checks, check)
			}
			complete = true
			return nil
		})
		if err != nil || count != 1 || !complete {
			return zero, invalidPostgresRestoreAccess()
		}
	}
	after, err := observe(ctx)
	if err != nil || !samePostgresRestoreEndpoint(before, after) || ctx.Err() != nil {
		return zero, invalidPostgresRestoreAccess()
	}
	digest, err := postgrescandidateaccess.ServingTargetsDigest(checks)
	if err != nil {
		return zero, invalidPostgresRestoreAccess()
	}
	return PostgresRestoreAccessObservation{
		Serving:      after,
		Review:       reviewRef,
		ChecksSHA256: digest,
		CheckCount:   len(checks),
	}, nil
}

func samePostgresRestoreEndpoint(expected, observed executionplan.PostgresServingObservation) bool {
	return observed.Validate() == nil && expected.Candidate == observed.Candidate &&
		expected.ServerVersion == observed.ServerVersion &&
		expected.PostmasterStartedAt.Equal(observed.PostmasterStartedAt) &&
		!observed.ObservedAt.Before(expected.ObservedAt)
}

const postgresRestoreAccessQuery = `BEGIN READ ONLY;
SELECT pg_catalog.host(pg_catalog.inet_server_addr()), pg_catalog.inet_server_port()::text,
  pg_catalog.current_setting('server_version_num'),
  pg_catalog.to_char(pg_catalog.pg_postmaster_start_time() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
  current_user::text, session_user::text, pg_catalog.current_database()::text
WHERE NOT pg_catalog.pg_is_in_recovery() AND pg_catalog.current_setting('transaction_read_only') = 'on';
ROLLBACK;`

func queryPostgresRestoreAccess(ctx context.Context, expected executionplan.PostgresServingObservation,
	check postgrescandidateaccess.ServingTarget, password []byte,
) error {
	address, err := netip.ParseAddr(expected.Candidate.Address)
	if err != nil {
		return invalidPostgresRestoreAccess()
	}
	return queryPostgresRestoreAccessAt(ctx, address, expected, check, password)
}

func queryPostgresRestoreAccessAt(
	ctx context.Context,
	address netip.Addr,
	expected executionplan.PostgresServingObservation,
	check postgrescandidateaccess.ServingTarget,
	password []byte,
) error {
	ctx, cancel := context.WithTimeout(ctx, postgresRestoreProbeTimeout)
	defer cancel()
	config, err := newPostgresAccessConfig()
	if err != nil {
		return invalidPostgresRestoreAccess()
	}
	config.Host, config.Port = address.String(), postgresRestoreProbePort
	config.User, config.Password, config.Database = check.Role, string(password), check.Database
	defer func() { config.Password = "" }()
	config.RequireAuth = "scram-sha-256"
	config.Fallbacks = nil
	// This probe uses the reviewed consumer role. PostgreSQL rejects backend
	// startup if that role attempts to set a superuser-only parameter, even
	// when its value is empty.
	config.RuntimeParams = map[string]string{
		"application_name": "groundplane-restore-access",
		"options":          "-c search_path=pg_catalog -c statement_timeout=3s -c default_transaction_read_only=on -c local_preload_libraries=",
	}
	config.MaxProtocolMessageBodyLen = 64 << 10
	config.LookupFunc = func(_ context.Context, host string) ([]string, error) {
		if host != address.String() {
			return nil, invalidPostgresRestoreAccess()
		}
		return []string{host}, nil
	}
	config.DialFunc = func(ctx context.Context, network, destination string) (net.Conn, error) {
		if network != "tcp" || destination != netip.AddrPortFrom(address, postgresRestoreProbePort).String() {
			return nil, invalidPostgresRestoreAccess()
		}
		return new(net.Dialer).DialContext(ctx, network, destination)
	}
	connection, err := pgconn.ConnectConfig(ctx, config)
	if err != nil {
		return invalidPostgresRestoreAccess()
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = connection.Close(closeCtx)
	}()
	results, err := connection.Exec(ctx, postgresRestoreAccessQuery).ReadAll()
	if err != nil || len(results) != 3 || results[0].CommandTag.String() != "BEGIN" ||
		results[2].CommandTag.String() != "ROLLBACK" || len(results[1].Rows) != 1 ||
		!matchesPostgresRestoreAccessRow(expected, check, results[1].Rows[0]) {
		return invalidPostgresRestoreAccess()
	}
	return nil
}

func matchesPostgresRestoreAccessRow(
	expected executionplan.PostgresServingObservation,
	check postgrescandidateaccess.ServingTarget,
	row [][]byte,
) bool {
	minor, found := strings.CutPrefix(expected.ServerVersion, "16.")
	release, err := strconv.Atoi(minor)
	if !found || err != nil || len(row) != 7 {
		return false
	}
	started, err := time.Parse(time.RFC3339Nano, string(row[3]))
	return err == nil && started.Equal(expected.PostmasterStartedAt) && string(row[0]) == expected.Candidate.Address &&
		string(row[1]) == strconv.Itoa(postgresRestoreProbePort) && string(row[2]) == strconv.Itoa(160000+release) &&
		string(row[4]) == check.Role && string(row[5]) == check.Role && string(row[6]) == check.Database
}

func invalidPostgresRestoreAccess() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL replacement could not verify the exact reviewed serving access")
}
