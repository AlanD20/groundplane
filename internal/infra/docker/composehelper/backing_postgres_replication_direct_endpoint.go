package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
)

func verifyDirectReplicationAlias(ctx context.Context, commands runner.Runner, alias string,
	serving executionplan.PostgresReplicationServingStarted, candidate, original string,
) error {
	before, err := readDirectReplicationMembers(ctx, commands, serving.NetworkID)
	if err != nil || before[candidate].EndpointID != serving.EndpointID || before[original].EndpointID != "" {
		return invalidReplicationProbe()
	}
	ids := make([]string, 0, len(before))
	for id := range before {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"Networks":{{json .NetworkSettings.Networks}}}`
	for batch := range slices.Chunk(ids, 32) {
		result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: append(
				[]string{"container", "inspect", "--format", format},
				batch...), CaptureLimitBytes: 512 * 1024})
		if err == nil {
			err = verifyDirectReplicationAliasBatch(result.Stdout, batch, before, alias, serving, candidate)
		}
		clear(result.Stdout)
		if err != nil {
			return err
		}
	}
	after, err := readDirectReplicationMembers(ctx, commands, serving.NetworkID)
	if err != nil || len(before) != len(after) {
		return invalidReplicationProbe()
	}
	for id, member := range before {
		if after[id] != member {
			return invalidReplicationProbe()
		}
	}
	return nil
}

type directReplicationMember struct{ EndpointID string }

func readDirectReplicationMembers(
	ctx context.Context,
	commands runner.Runner,
	networkID string,
) (map[string]directReplicationMember, error) {
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"network",
			"inspect",
			"--format",
			"{{json .Containers}}",
			networkID,
		}, CaptureLimitBytes: 256 * 1024})
	defer clear(result.Stdout)
	var members map[string]directReplicationMember
	if err != nil || json.Unmarshal(result.Stdout, &members) != nil || len(members) == 0 || len(members) > 384 {
		return nil, invalidReplicationProbe()
	}
	for id, member := range members {
		if !workloadimage.LocalIDValid("sha256:"+id) || !workloadimage.LocalIDValid("sha256:"+member.EndpointID) {
			return nil, invalidReplicationProbe()
		}
	}
	return members, nil
}

func verifyDirectReplicationAliasBatch(raw []byte, ids []string, members map[string]directReplicationMember,
	alias string, serving executionplan.PostgresReplicationServingStarted, candidate string,
) error {
	lines := bytes.Split(bytes.TrimSpace(raw), []byte{'\n'})
	if len(lines) != len(ids) {
		return invalidReplicationProbe()
	}
	for i, line := range lines {
		var member postgresRollbackTopologyMember
		if json.Unmarshal(line, &member) != nil || member.ID != ids[i] {
			return invalidReplicationProbe()
		}
		attached, ok := member.Networks[serving.Network]
		if !ok || attached.NetworkID != serving.NetworkID || attached.EndpointID != members[member.ID].EndpointID {
			return invalidReplicationProbe()
		}
		hasAlias := matchesPostgresRollbackAlias(member.Name, alias)
		for _, name := range slices.Concat(attached.Aliases, attached.DNSNames) {
			hasAlias = hasAlias || matchesPostgresRollbackAlias(name, alias)
		}
		if hasAlias != (member.ID == candidate) ||
			member.ID == candidate && attached.IPAddress != serving.Address.String() {
			return invalidReplicationProbe()
		}
	}
	return nil
}
