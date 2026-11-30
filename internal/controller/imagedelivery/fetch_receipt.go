package imagedelivery

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadServiceFetchReceipt resolves only an existing, exact Service Fetch.
// An absent receipt returns the comparison needed to close its admission.
func (service *Service) ReadServiceFetchReceipt(ctx context.Context, serviceID, requested, key string,
	scope workexecution.Scope,
) (*idempotencyrecord.IdempotencyResponse, keyvalue.Condition, error) {
	if ids.Validate(ids.KindService, serviceID) != nil || ids.Validate(ids.KindTenant, scope.TenantID) != nil ||
		ids.Validate(
			ids.KindProject,
			scope.ProjectID,
		) != nil || ids.Validate(ids.KindEnvironment, scope.EnvironmentID) != nil {
		return nil, keyvalue.Condition{}, errs.New(
			errs.KindValidationFailed,
			"Fetch receipt requires exact Service scope",
		)
	}
	if _, err := imagefetch.ParseRequested(requested); err != nil {
		return nil, keyvalue.Condition{}, err
	}
	locator, evidence, err := service.protectImageIntent(ctx, requested, key, false, nil, scope, serviceID)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	defer evidence.Destroy()
	existing, found, err := service.intents.ResolveOperationRootExisting(ctx, service.evidence, locator, evidence)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	if found {
		response, err := replay(existing)
		return &response, keyvalue.Condition{}, err
	}
	marker, err := idempotencyrecord.IdempotencyMarkerKey(locator)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	return nil, keyvalue.Condition{Key: marker}, nil
}
