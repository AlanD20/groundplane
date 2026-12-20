package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
)

type PostgresDataIdentity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

// InspectPostgresRetainedData opens only the exact managed predecessor data
// directory. The caller must bind the result to the original clean-stop
// observation in the same authenticated forward fence receipt.
func InspectPostgresRetainedData(
	ctx context.Context,
	volumeRoot string,
	target backingchange.FenceTarget,
) (PostgresDataIdentity, error) {
	if ctx == nil || target.Engine != backingchange.Postgres || target.Validate() != nil {
		return PostgresDataIdentity{}, invalidPostgresRollbackInspection()
	}
	if err := ctx.Err(); err != nil {
		return PostgresDataIdentity{}, err
	}
	directory, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID},
	)
	if err != nil {
		return PostgresDataIdentity{}, err
	}
	device, inode, err := environmentdirectoryhelper.InspectRetainedPostgresData(ctx, directory, target.DataVolumeKey)
	if err != nil {
		return PostgresDataIdentity{}, err
	}
	return PostgresDataIdentity{Device: device, Inode: inode}, nil
}
