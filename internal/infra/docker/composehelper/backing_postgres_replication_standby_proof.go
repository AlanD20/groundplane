package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func verifyPrivatePostgresStandbyReplay(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationStandbyInput,
	observed privatePostgresStandbyInspection,
) (postgres16protocol.PhysicalReplay, error) {
	var zero postgres16protocol.PhysicalReplay
	network, err := networkname.New(input.Network)
	if err != nil {
		return zero, err
	}
	pair := postgresReplicationPair{Plan: input.Scope.Plan, Network: network, NetworkID: input.NetworkID,
		Slot: input.SlotReceipt.Intent.Slot, Source: input.Scope.Source,
		Candidate: PostgresReplicationRuntime{Target: backingchange.FenceTarget{ContainerID: input.ContainerID},
			EndpointID: observed.Endpoint.EndpointID, Address: observed.Endpoint.Address}}
	pair.Source.EndpointID, pair.Source.Address = input.SourceEndpointID, input.SourceAddress
	if err := inspectPostgresStandbyBridge(ctx, taskRunner, pair, false); err != nil {
		return zero, err
	}
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, taskRunner, id, kind)
	}
	deadline := time.NewTimer(0)
	defer deadline.Stop()
	for {
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-deadline.C:
		}
		proof, err := readPrivatePostgresStandbyProof(ctx, query, pair, input.SlotReceipt.Source)
		if err == nil {
			// Confirm that the same private topology spans the independent
			// source sender and standby receiver observations.
			if err := inspectPostgresStandbyBridge(ctx, taskRunner, pair, false); err != nil {
				return zero, err
			}
			return proof, nil
		}
		deadline.Reset(250 * time.Millisecond)
	}
}

func inspectPostgresStandbyBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	pair postgresReplicationPair,
	candidateExited bool,
) error {
	const format = `{"Id":{{json .Id}},"Name":{{json .Name}},"Internal":{{json .Internal}},"Driver":{{json .Driver}},` +
		`"Labels":{{json .Labels}},"Options":{{json .Options}},"Containers":{{json .Containers}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", format, pair.NetworkID}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	return validatePostgresReplicationNetwork(result.Stdout, pair, pair.Network, candidateExited)
}

func readPrivatePostgresStandbyProof(
	ctx context.Context,
	query postgresReplicationQueryRunner,
	pair postgresReplicationPair,
	reserved postgres16protocol.ReplicationIdentity,
) (postgres16protocol.PhysicalReplay, error) {
	var zero postgres16protocol.PhysicalReplay
	id := pair.Source.Target.ContainerID
	primary, err := replicationFields(ctx, query, id, replicationPrimary, 3)
	if err != nil || primary[1] != "f" {
		return zero, invalidReplicationProbe()
	}
	if _, err := postgres16protocol.ParseServerVersion(primary[0]); err != nil {
		return zero, err
	}
	before, err := replicationIdentity(ctx, query, id)
	if err != nil || !meetsPostgresReplicationFloor(before, reserved) {
		return zero, invalidReplicationProbe()
	}
	proof, err := observePostgresStandby(ctx, pair, query)
	if err != nil {
		return zero, err
	}
	after, err := replicationIdentity(ctx, query, id)
	if err != nil || !meetsPostgresReplicationFloor(after, before) {
		return zero, invalidReplicationProbe()
	}
	if err := proof.ValidateCutoff(reserved); err != nil {
		return zero, err
	}
	return proof, nil
}
