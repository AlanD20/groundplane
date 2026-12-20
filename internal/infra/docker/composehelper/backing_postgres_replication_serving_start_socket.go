package composehelper

import (
	"context"
	"path/filepath"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func confirmPostgresReplicationDistinctServingSocket(ctx context.Context, commands runner.Runner,
	originalID, candidateID, candidateSocket string,
) error {
	original, err := readManagedPostgresStartedContainer(ctx, commands, originalID)
	if err != nil || original.ID != originalID {
		return invalidReplicationProbe()
	}
	candidate, err := readManagedPostgresStartedContainer(ctx, commands, candidateID)
	if err != nil || candidate.ID != candidateID {
		return invalidReplicationProbe()
	}
	return verifyPostgresReplicationDistinctServingSocket(original.Mounts, candidate.Mounts, candidateSocket)
}

func verifyPostgresReplicationDistinctServingSocket(
	original, candidate []dormantPostgresMount,
	candidateSocket string,
) error {
	var socket dormantPostgresMount
	for _, mount := range candidate {
		if mount.Destination == postgres16protocol.SocketDirectory {
			if socket.Destination != "" || mount.Type != "volume" || mount.Name == "" ||
				mount.Name != candidateSocket ||
				!filepath.IsAbs(mount.Source) ||
				!mount.Writable {
				return invalidReplicationProbe()
			}
			socket = mount
		}
	}
	if socket.Destination == "" {
		return invalidReplicationProbe()
	}
	for _, mount := range original {
		if mount.Type == "volume" && mount.Name == socket.Name ||
			filepath.IsAbs(mount.Source) && managedProvisionPathsOverlap(mount.Source, socket.Source) {
			return errs.New(
				errs.KindStateConflict,
				"the original and candidate PostgreSQL containers share the candidate Unix socket mount; Start requires separate socket storage",
			)
		}
	}
	return nil
}
