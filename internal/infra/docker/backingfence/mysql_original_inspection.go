package backingfence

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// InspectMySQLOriginal surrounds the confined storage identity read with the
// exact original Docker checks. It is suitable for readback, not for granting
// a missing-primary census or proving a clean MySQL shutdown by itself.
func (executor *Executor) InspectMySQLOriginal(ctx context.Context, prior backingchange.DirectPredecessor) (
	Observation, backingchange.MySQLFenceStorage, error,
) {
	var noStorage backingchange.MySQLFenceStorage
	if executor == nil || executor.docker == nil || ctx == nil || prior.Target.Engine != MySQL ||
		prior.Validate(executor.volumeRoot) != nil {
		return Observation{}, noStorage, errs.New(
			errs.KindValidationFailed,
			"MySQL predecessor inspection requires its approved original authority",
		)
	}
	before, err := executor.Inspect(ctx, prior.Target)
	if err != nil {
		return Observation{}, noStorage, err
	}
	if before.Status == Absent {
		return Observation{}, noStorage, errs.New(
			errs.KindStateConflict,
			"original MySQL runtime is missing during the exact predecessor inspection",
		)
	}
	storage, err := mysqlrestorecandidate.ReadOriginalStorage(ctx, executor.volumeRoot, prior)
	if err != nil {
		return Observation{}, noStorage, err
	}
	confirmed, err := executor.Inspect(ctx, prior.Target)
	if err != nil {
		return Observation{}, noStorage, err
	}
	if confirmed != before {
		return Observation{}, noStorage, errs.New(
			errs.KindStateConflict,
			"original MySQL runtime changed during storage inspection",
		)
	}
	return confirmed, storage, nil
}
