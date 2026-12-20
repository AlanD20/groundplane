package composehelper

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

const maximumPostgresPromotionHistoryBytes = 64 * 1024

type postgresPrivatePromotionState struct {
	InRecovery bool
	Receiving  bool
}

func readPostgresPrivatePromotionState(
	ctx context.Context,
	commands runner.Runner,
	id string,
) (postgresPrivatePromotionState, error) {
	const sql = `SELECT pg_catalog.pg_is_in_recovery(), EXISTS (SELECT 1 FROM pg_catalog.pg_stat_wal_receiver),
		current_setting('listen_addresses') = '',
		current_setting('hba_file') = '` + privateStandbyAccess + `/pg_hba.conf',
		current_setting('server_version')`
	query := func(ctx context.Context, id string, _ replicationQuery) ([]byte, error) {
		return runPostgresSlotSQL(ctx, commands, id, sql, true)
	}
	fields, err := replicationFields(ctx, query, id, replicationPrimary, 5)
	if err != nil {
		return postgresPrivatePromotionState{}, err
	}
	if fields[0] != "t" && fields[0] != "f" || fields[1] != "t" && fields[1] != "f" || fields[2] != "t" ||
		fields[3] != "t" {
		return postgresPrivatePromotionState{}, invalidReplicationProbe()
	}
	if _, err := postgres16protocol.ParseServerVersion(fields[4]); err != nil {
		return postgresPrivatePromotionState{}, err
	}
	return postgresPrivatePromotionState{InRecovery: fields[0] == "t", Receiving: fields[1] == "t"}, nil
}

func dispatchPostgresPrivatePromotion(ctx context.Context, commands runner.Runner, id string,
	grant backingchange.PostgresReplicationPrivatePromotionGrant,
) {
	intent := grant.Preflight.Intent
	expires := grant.ExpiresAt.UTC().Truncate(time.Microsecond)
	startsBefore := expires.Add(-postgresReplicationSlotStatementTimeout)
	if grant.Replay || !validPostgresPrivatePromotionGrant(grant, intent) || ctx.Err() != nil ||
		!time.Now().Before(startsBefore) {
		return
	}
	name := "gp_private_promote_" + strconv.FormatInt(grant.Revision, 16)
	sql := fmt.Sprintf(
		`SELECT CASE WHEN pg_catalog.clock_timestamp() < '%s'::timestamptz
		AND pg_catalog.current_setting('application_name') = '%s'
		AND pg_catalog.pg_is_in_recovery() AND NOT pg_catalog.pg_is_wal_replay_paused()
		AND (SELECT system_identifier::text FROM pg_catalog.pg_control_system()) = '%s'
		AND pg_catalog.pg_last_wal_replay_lsn() >= '%s'::pg_lsn
		AND pg_catalog.current_setting('listen_addresses') = ''
		AND pg_catalog.current_setting('hba_file') = '`+privateStandbyAccess+`/pg_hba.conf'
		THEN CASE WHEN pg_catalog.clock_timestamp() < '%s'::timestamptz
			THEN pg_catalog.pg_promote(false) ELSE false END ELSE false END`,
		startsBefore.Format(
			time.RFC3339Nano,
		),
		name,
		intent.Source.SystemID,
		grant.Preflight.Replay.ReplayLSN,
		expires.Format(time.RFC3339Nano),
	)
	raw, _ := runNamedPostgresReplicationSQL(ctx, commands, id, sql, true, 2*1024, name)
	clear(raw)
}

func readPostgresPromotionTimelineFork(
	ctx context.Context,
	commands runner.Runner,
	id string,
	timeline uint32,
) (uint32, string, error) {
	if timeline < 2 {
		return 0, "", invalidReplicationProbe()
	}
	sql := fmt.Sprintf(`SELECT pg_catalog.encode(pg_catalog.pg_read_binary_file('pg_wal/%08X.history', 0, %d), 'hex')`,
		timeline, maximumPostgresPromotionHistoryBytes+1)
	encoded, err := runPostgresReplicationSQL(
		ctx,
		commands,
		id,
		sql,
		true,
		2*(maximumPostgresPromotionHistoryBytes+1)+2,
	)
	defer clear(encoded)
	if err != nil {
		return 0, "", err
	}
	line, ok := strings.CutSuffix(string(encoded), "\n")
	if !ok || len(line) > 2*maximumPostgresPromotionHistoryBytes || line == "" {
		return 0, "", invalidReplicationProbe()
	}
	raw, err := hex.DecodeString(line)
	defer clear(raw)
	if err != nil {
		return 0, "", invalidReplicationProbe()
	}
	return parsePostgresPromotionTimelineFork(raw, timeline)
}

func parsePostgresPromotionTimelineFork(raw []byte, timeline uint32) (uint32, string, error) {
	if len(raw) == 0 || len(raw) > maximumPostgresPromotionHistoryBytes || raw[len(raw)-1] != '\n' ||
		strings.ContainsRune(string(raw), '\x00') {
		return 0, "", invalidReplicationProbe()
	}
	var parent, position uint64
	var fork string
	for row := range strings.SplitSeq(string(raw), "\n") {
		row = strings.TrimSpace(row)
		if row == "" || strings.HasPrefix(row, "#") {
			continue
		}
		fields := strings.Fields(row)
		if len(fields) < 2 {
			return 0, "", invalidReplicationProbe()
		}
		id := positiveReplicationNumber(fields[0], 32)
		lsn, err := postgres16protocol.ParseWALLSN(fields[1])
		if err != nil || id <= parent || id >= uint64(timeline) || lsn < position {
			return 0, "", invalidReplicationProbe()
		}
		parent, position, fork = id, lsn, fields[1]
	}
	if parent == 0 {
		return 0, "", invalidReplicationProbe()
	}
	return uint32(parent), fork, nil
}
