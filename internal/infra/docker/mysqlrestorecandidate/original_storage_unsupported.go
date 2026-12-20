//go:build !linux

package mysqlrestorecandidate

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func ReadOriginalStorage(
	ctx context.Context,
	_ string,
	_ backingchange.DirectPredecessor,
) (backingchange.MySQLFenceStorage, error) {
	return backingchange.MySQLFenceStorage{}, stateError(
		ctx,
		"MySQL predecessor storage readback requires Linux descriptor confinement",
	)
}
