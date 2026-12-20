package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// CatalogEvidence measures live source inventory and the pinned backup tool.
// The physical archive's own manifest provides the separate staged-byte proof.
type CatalogEvidence struct {
	Format                 backupobject.SourceFormat
	SourceServerVersion    string
	BackupToolVersion      string
	CatalogInventorySHA256 [sha256.Size]byte
}

type captureCatalog struct {
	evidence   CatalogEvidence
	sourceLine string
}

// ObserveVersions queries the attested local source using one read-only
// transaction. The tool only returns a normalized version and an inventory
// digest. Database names, role names, and grant definitions stay inside SQL.
func (executor *Executor) ObserveVersions(ctx context.Context, request CaptureRequest) (CatalogEvidence, error) {
	observed, err := executor.observeCatalog(ctx, request)
	return observed.evidence, err
}

func (executor *Executor) observeCatalog(ctx context.Context, request CaptureRequest) (captureCatalog, error) {
	if err := validateCaptureRequest(request); err != nil {
		return captureCatalog{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	if err := executor.requireCapturedSource(ctx, request.Source); err != nil {
		return captureCatalog{}, err
	}
	if err := executor.observeStage(ctx, request.Stage); err != nil {
		return captureCatalog{}, err
	}
	output, err := executor.runTool(
		ctx,
		request.Stage,
		"catalog",
		request.Source.Socket.DockerName(),
		toolboxMountStageNone,
		"psql",
		"--host="+socketDirectory,
		"--username=postgres",
		"--dbname=postgres",
		"--no-password",
		"--no-psqlrc",
		"--quiet",
		"--tuples-only",
		"--no-align",
		"--set=ON_ERROR_STOP=1",
		"--command",
		instanceCatalogQuery,
	)
	if err != nil {
		return captureCatalog{}, err
	}
	defer clear(output)
	version, err := executor.runTool(
		ctx,
		request.Stage,
		"version",
		"",
		toolboxMountStageNone,
		"pg_basebackup",
		"--version",
	)
	if err != nil {
		return captureCatalog{}, err
	}
	defer clear(version)
	if err := executor.requireCapturedSource(ctx, request.Source); err != nil {
		return captureCatalog{}, err
	}
	toolVersion, err := parsePackagedToolVersion(version)
	if err != nil {
		return captureCatalog{}, err
	}
	return parseCaptureCatalog(strings.TrimSuffix(string(output), "\n"), toolVersion)
}

// A row digest bounds the final aggregate independently of an individual
// database's ACL size. OIDs and collation-independent ordering produce the
// same encoding for the same catalog relations. Passwords and role config
// values are not inputs to the digest.
const instanceCatalogQuery = `BEGIN READ ONLY;
SET LOCAL statement_timeout = '8s';
SET LOCAL TIME ZONE 'UTC';
SET LOCAL DateStyle = 'ISO, YMD';
WITH entries(kind, value) AS MATERIALIZED (
	SELECT kind, value FROM (
		SELECT 'db' AS kind, pg_catalog.jsonb_build_array(oid, datname, datdba, encoding,
			datlocprovider, datcollate, datctype, daticulocale, daticurules, datcollversion,
			datallowconn, datconnlimit, datistemplate, datacl) AS value
		FROM pg_catalog.pg_database
		UNION ALL
		SELECT 'role', pg_catalog.jsonb_build_array(oid, rolname, rolsuper, rolinherit,
			rolcreaterole, rolcreatedb, rolcanlogin, rolreplication, rolconnlimit, rolbypassrls, rolvaliduntil)
		FROM pg_catalog.pg_roles
		UNION ALL
		SELECT 'member', pg_catalog.jsonb_build_array(roleid, member, grantor, admin_option,
			inherit_option, set_option)
		FROM pg_catalog.pg_auth_members
	) AS inventory LIMIT 4097
), hashes AS (
	SELECT kind || ':' || pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(value::text, 'UTF8')), 'hex') AS row_hash
	FROM entries
), observed_version AS (
	SELECT pg_catalog.current_setting('server_version_num')::integer AS number,
		EXTRACT(EPOCH FROM pg_catalog.pg_postmaster_start_time())::text AS started_at
)
SELECT (number / 10000)::text || '.' || (number % 10000)::text || E'\t' ||
	CASE WHEN count(*) BETWEEN 1 AND 4096 THEN
		pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(
			'groundplane-postgres-instance-live-catalog-v1:' || pg_catalog.string_agg(row_hash, ',' ORDER BY row_hash COLLATE pg_catalog."C"), 'UTF8')), 'hex')
	ELSE 'unsupported' END || E'\t' || started_at
FROM hashes CROSS JOIN observed_version
WHERE number / 10000 = 16 AND NOT pg_catalog.pg_is_in_recovery()
	AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_tablespace WHERE spcname NOT IN ('pg_default', 'pg_global'))
GROUP BY number, started_at;
COMMIT;`

func parsePackagedToolVersion(tool []byte) (string, error) {
	toolVersion, toolPrefix := strings.CutPrefix(strings.TrimSpace(string(tool)), "pg_basebackup (PostgreSQL) ")
	parsedTool, toolErr := postgres16protocol.ParseServerVersion(toolVersion)
	if !toolPrefix || toolErr != nil {
		return "", errs.New(errs.KindStateConflict, "postgres instance backup tool version is invalid")
	}
	return parsedTool, nil
}

func parseCaptureCatalog(sourceLine, toolVersion string) (captureCatalog, error) {
	sourceVersion, identity, versionOK := strings.Cut(sourceLine, "\t")
	digest, startedAt, identityOK := strings.Cut(identity, "\t")
	if !versionOK || !identityOK || !validPostmasterStart(startedAt) {
		return captureCatalog{}, errs.New(
			errs.KindStateConflict,
			"postgres instance catalog probe lacks a stable server start",
		)
	}
	evidence, err := catalogEvidence(sourceVersion, toolVersion, digest)
	if err != nil {
		return captureCatalog{}, err
	}
	return captureCatalog{evidence: evidence, sourceLine: sourceLine}, nil
}

func validPostmasterStart(value string) bool {
	seconds, fraction, valid := strings.Cut(value, ".")
	stamp, timeErr := strconv.ParseUint(seconds, 10, 64)
	microseconds, fractionErr := strconv.ParseUint(fraction, 10, 32)
	return valid && timeErr == nil && fractionErr == nil && stamp > 0 && len(seconds) <= 12 &&
		strconv.FormatUint(stamp, 10) == seconds && len(fraction) == 6 && microseconds < 1_000_000
}

func catalogEvidence(sourceVersion, toolVersion, digest string) (CatalogEvidence, error) {
	var evidence CatalogEvidence
	parsedSource, sourceErr := postgres16protocol.ParseServerVersion(sourceVersion)
	parsedTool, toolErr := postgres16protocol.ParseServerVersion(toolVersion)
	if sourceErr != nil || parsedSource != sourceVersion || toolErr != nil || parsedTool != toolVersion ||
		len(digest) != sha256.Size*2 || digest != strings.ToLower(digest) {
		return CatalogEvidence{}, errs.New(
			errs.KindStateConflict,
			"postgres instance catalog or tool version evidence is invalid",
		)
	}
	if _, err := hex.Decode(evidence.CatalogInventorySHA256[:], []byte(digest)); err != nil ||
		evidence.CatalogInventorySHA256 == ([sha256.Size]byte{}) {
		return CatalogEvidence{}, errs.New(errs.KindStateConflict, "postgres instance catalog digest is invalid")
	}
	evidence.Format = backupobject.SourceFormatPostgresInstance
	evidence.SourceServerVersion = parsedSource
	evidence.BackupToolVersion = parsedTool
	return evidence, nil
}
