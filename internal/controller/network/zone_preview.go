package network

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type zoneDesiredInitializer interface {
	InitializeEnvironmentDesiredStateGuarded(context.Context, string, idempotency.IdempotencyLocator,
		idempotency.ProtectedIntentRecord, time.Time, []keyvalue.Condition) (int64, error)
}

// CreateZoneGuarded admits the native desired Zone mutation for an exact
// internal lifecycle generation and its already reviewed desired baseline.
func (service *Service) CreateZoneGuarded(ctx context.Context, input api.ZoneCreate, key string,
	baselineHead int64, guards []keyvalue.Condition,
) (idempotency.IdempotencyResponse, error) {
	if baselineHead < 0 || len(guards) == 0 {
		return idempotency.IdempotencyResponse{}, errs.New(
			errs.KindValidationFailed,
			"Zone creation authority is required",
		)
	}
	return service.zoneMutations.createZone(ctx, input, key, baselineHead, guards)
}
