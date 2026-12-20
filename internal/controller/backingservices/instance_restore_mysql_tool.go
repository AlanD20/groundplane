package backingservices

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"google.golang.org/protobuf/proto"
)

func (service *InstanceRestoreReviewService) sealMySQLRestoreTool(ctx context.Context,
	runtime InstanceRestoreRuntimeReview,
) (InstanceRestoreRuntimeReview, error) {
	if service.mysqlTools == nil {
		return InstanceRestoreRuntimeReview{}, errs.New(errs.KindStrategyNotImplemented,
			"an authenticated MySQL Shell installation is required for instance restore")
	}
	if runtime.Compose.GetMysqlRestoreTool() != nil {
		return InstanceRestoreRuntimeReview{}, invalidInstanceRestoreReview()
	}
	tool, err := service.mysqlTools(ctx, runtime.ReadRevision)
	if err != nil {
		return InstanceRestoreRuntimeReview{}, err
	}
	if tool.Pin.HostID != runtime.Predecessor.HostID || len(tool.Conditions) == 0 {
		return InstanceRestoreRuntimeReview{}, invalidInstanceRestoreReview()
	}
	wire, err := executionplan.EncodeBackingInstanceMySQLTool(tool.Pin)
	if err != nil {
		return InstanceRestoreRuntimeReview{}, err
	}
	runtime.Conditions, err = keyvalue.MergeExactGuards(runtime.Conditions, tool.Conditions)
	if err != nil {
		return InstanceRestoreRuntimeReview{}, err
	}
	runtime.Compose = proto.CloneOf(runtime.Compose)
	runtime.Compose.MysqlRestoreTool = wire
	return service.sealMySQLServingRoot(ctx, runtime)
}
