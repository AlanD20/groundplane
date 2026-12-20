package backup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workloadseal"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type MySQLShellSelection struct {
	Pin        mysql84protocol.RestoreToolPin
	Conditions []keyvalue.Condition
}

type MySQLInstanceRestoreToolSelector func(context.Context, int64) (MySQLShellSelection, error)

// NewCompiledMySQLInstanceRestoreToolSelector observes the authenticated
// local Agent at the restore review's exact read revision. This matches the
// current restore work placement and requires available restore staging.
// Prepare and Apply still own readiness for BackingChange host effects.
func NewCompiledMySQLInstanceRestoreToolSelector(
	store keyvalue.Store, images workloadseal.Resolver,
) (MySQLInstanceRestoreToolSelector, error) {
	return newCompiledMySQLToolSelector(store, images, workexecution.Restore)
}
