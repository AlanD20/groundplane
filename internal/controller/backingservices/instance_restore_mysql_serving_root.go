package backingservices

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type MySQLServingRootReviewer func(context.Context, *agentpb.BackingInstanceRuntime, int64) (
	*agentpb.BackingInstanceMySQLServingRoot, []keyvalue.Condition, error,
)

func (service *InstanceRestoreReviewService) ConfigureMySQLServingRootReview(review MySQLServingRootReviewer) error {
	if service == nil || service.mysqlRoot != nil || review == nil {
		return errs.New(errs.KindInternal, "MySQL serving root review configuration is invalid")
	}
	service.mysqlRoot = review
	return nil
}

func (service *InstanceRestoreReviewService) sealMySQLServingRoot(ctx context.Context,
	runtime InstanceRestoreRuntimeReview,
) (InstanceRestoreRuntimeReview, error) {
	if service.mysqlRoot == nil {
		return InstanceRestoreRuntimeReview{}, errs.New(errs.KindStrategyNotImplemented,
			"an acknowledged MySQL serving root is required for instance restore")
	}
	if runtime.Compose.GetMysqlServingRoot() != nil {
		return InstanceRestoreRuntimeReview{}, invalidInstanceRestoreReview()
	}
	pin, guards, err := service.mysqlRoot(ctx, runtime.Compose, runtime.ReadRevision)
	if err != nil {
		return InstanceRestoreRuntimeReview{}, err
	}
	if executionplan.ValidateMySQLServingRootPin(pin) != nil || len(guards) == 0 ||
		pin.GetEncryptedGeneration().GetModRevision() > runtime.ReadRevision {
		return InstanceRestoreRuntimeReview{}, invalidInstanceRestoreReview()
	}
	runtime.Conditions, err = keyvalue.MergeExactGuards(runtime.Conditions, guards)
	if err != nil {
		return InstanceRestoreRuntimeReview{}, err
	}
	runtime.Compose.MysqlServingRoot = proto.CloneOf(pin)
	return runtime, nil
}
