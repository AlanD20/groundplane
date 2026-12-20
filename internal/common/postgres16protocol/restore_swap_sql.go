package postgres16protocol

import (
	"encoding/base32"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
)

const restoreSwapSessionSQL = "SET search_path TO pg_catalog; SET synchronous_commit TO on;"
const restoreSwapArgumentMarker = "--command=" + restoreSwapSessionSQL + " /* groundplane-restore-v1 "

// RestoreCandidateName is reserved for the private database of one restore.
func RestoreCandidateName(nonce Nonce) string {
	return "gp_restore_" + restoreDatabaseSuffix(nonce)
}

func restoreDatabaseSuffix(nonce Nonce) string {
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(nonce[:]))
}

// RestoreSwapArguments builds the closed psql program for a single-database restore.
func RestoreSwapArguments(request Request) []string {
	if !postgresidentity.ValidGenerated(request.Database) || !postgresidentity.ValidGenerated(request.Role) ||
		request.RestoreNonce == (Nonce{}) {
		return nil
	}
	candidate := RestoreCandidateName(request.RestoreNonce)
	prior := "gp_retired_" + restoreDatabaseSuffix(request.RestoreNonce)
	connectTo := "postgres"
	if request.Operation == OperationRestoreGrants {
		connectTo = candidate
	} else if request.Operation == OperationRestoreStatus {
		connectTo = request.Database
	}
	arguments := []string{
		"psql", "--no-psqlrc", "--quiet", "--tuples-only", "--no-align",
		"--set=ON_ERROR_STOP=1", "--host=/var/run/postgresql", "--username=postgres", "--no-password",
		"--dbname=" + connectTo,
		restoreSwapArgumentMarker + request.Database + " " + request.Role + " " + request.RestoreNonce.String() + " */",
	}
	replace := strings.NewReplacer(
		"@live@", "'"+request.Database+"'",
		"@role@", "'"+request.Role+"'",
		"@nonce@", "'"+request.RestoreNonce.String()+"'",
		"@candidate@", "'"+candidate+"'",
		"@prior@", "'"+prior+"'",
		"@candidateIdentifier@", `"`+candidate+`"`,
		"@priorIdentifier@", `"`+prior+`"`,
	)
	addCommands := func(commands ...string) {
		for _, command := range commands {
			arguments = append(arguments, "--command="+replace.Replace(command))
		}
	}
	if request.Operation == OperationRestoreStatus {
		addCommands(restoreSwapCheckGrants, restoreSwapScope+`
SELECT COALESCE((SELECT CASE WHEN phase = 'granted' THEN 'prepared' ELSE phase END
                 FROM checked), 'invalid');`)
		return arguments
	}

	const lockRestore = `DO $gp$ BEGIN
		  PERFORM pg_advisory_lock(hashtextextended('groundplane database restore ' || @live@, 0));
		END $gp$;`
	const createScope = "CREATE TEMP VIEW pg_temp.restore_swap_scope AS " + restoreSwapScope + "SELECT * FROM checked;"
	addCommands(lockRestore, createScope)
	const beginWrite = "BEGIN; LOCK TABLE pg_catalog.pg_database IN SHARE ROW EXCLUSIVE MODE;"
	const finish = "SELECT 'ok';"
	switch request.Operation {
	case OperationRestorePrepare:
		addCommands(
			restoreSwapRequireAbsent,
			"CREATE DATABASE @candidateIdentifier@ WITH TEMPLATE template0 OWNER postgres ALLOW_CONNECTIONS false;",
			beginWrite,
			restoreSwapPrepare,
			"COMMIT;",
			"\\connect "+candidate+" postgres",
			restoreSwapSessionSQL,
			lockRestore,
			createScope,
			beginWrite,
			restoreSwapPrepareSchema,
			"COMMIT;",
			finish,
		)
	case OperationRestoreGrants:
		addCommands(beginWrite, restoreSwapGrants, "COMMIT;", finish)
	case OperationRestorePromote:
		addCommands(beginWrite, restoreSwapPromote, "COMMIT;", finish)
	case OperationRestoreCleanup:
		addCommands(
			restoreSwapRequirePromoted,
			"DROP DATABASE IF EXISTS @priorIdentifier@;",
			restoreSwapRequireClean,
			finish,
		)
	default:
		return nil
	}
	return arguments
}

func validRestoreSwapArguments(operation Operation, values []string) bool {
	if len(values) <= 10 {
		return false
	}
	marker, ok := strings.CutPrefix(values[10], restoreSwapArgumentMarker)
	if !ok {
		return false
	}
	marker, ok = strings.CutSuffix(marker, " */")
	if !ok {
		return false
	}
	fields := strings.Split(marker, " ")
	if len(fields) != 3 {
		return false
	}
	nonce, err := ParseNonce(fields[2])
	if err != nil {
		return false
	}
	return equalArgumentValues(values, RestoreSwapArguments(Request{
		Operation: operation, Database: fields[0], Role: fields[1], RestoreNonce: nonce,
	}))
}
