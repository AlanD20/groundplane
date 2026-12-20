package composehelper

import "github.com/AlanD20/groundplane/internal/common/backingchange"

// SealPostgresReplicationRuntime creates the native runtime reference from
// the exact prepared or observed container and the managed data directory.
// The separate private replication network is validated during observation.
func SealPostgresReplicationRuntime(inputID string, target backingchange.FenceTarget, data PostgresDataIdentity,
	configHash string,
) (backingchange.RuntimeGeneration, error) {
	pin := backingchange.PostgresReplicationRuntimePin{
		Target:     target,
		Storage:    backingchange.PostgresStorageIdentity(data),
		ConfigHash: configHash,
	}
	return pin.Reference(inputID)
}

func validReplicationDockerID(id string) bool {
	return len(id) == 64 && validComponentContainerID(id)
}
