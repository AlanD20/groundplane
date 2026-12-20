//go:build !linux

package pginstancebackup

import (
	"context"
	"os"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

func interruptedSeedPayloadNonempty(*os.File) (bool, error) {
	return false, invalidReplicationSeed()
}

func observeReplicationSeedPayload(
	context.Context,
	*instancestage.Stage,
) (backingchange.PostgresStorageIdentity, string, error) {
	return backingchange.PostgresStorageIdentity{}, "", invalidReplicationSeed()
}

func observeReplicationSeedStorage(
	context.Context,
	*instancestage.Stage,
	bool,
) (backingchange.PostgresStorageIdentity, string, error) {
	return backingchange.PostgresStorageIdentity{}, "", invalidReplicationSeed()
}
