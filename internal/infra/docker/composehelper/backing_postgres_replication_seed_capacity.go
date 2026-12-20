package composehelper

import (
	"context"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

// EstimatePostgresReplicationSeedCapacity measures the exact original data
// and reserves additional room for growth and the approved retained WAL.
func EstimatePostgresReplicationSeedCapacity(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationSlotInput,
	receipt backingchange.PostgresReplicationSlotReceipt,
) (uint64, error) {
	if ctx == nil || commands == nil {
		return 0, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := ConfirmPostgresReplicationSeedSlot(ctx, commands, input, receipt, ""); err != nil {
		return 0, err
	}
	dataPath := backingchange.Postgres.DataPath()
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 1024,
		Args: []string{"container", "exec", "--user", "70:70", input.Source.Target.ContainerID, "du", "-sk", dataPath}})
	if err != nil {
		return 0, err
	}
	defer clear(result.Stdout)
	fields := strings.Fields(string(result.Stdout))
	if len(fields) != 2 || fields[1] != dataPath || input.MaximumRetainedWALBytes <= 0 {
		return 0, invalidReplicationProbe()
	}
	kib, err := strconv.ParseUint(fields[0], 10, 64)
	wal := uint64(input.MaximumRetainedWALBytes)
	if err != nil || kib == 0 || kib > (math.MaxUint64-wal)/2048 {
		return 0, invalidReplicationProbe()
	}
	if err := ConfirmPostgresReplicationSeedSlot(ctx, commands, input, receipt, ""); err != nil {
		return 0, err
	}
	return kib*2048 + wal, nil
}
