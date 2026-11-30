package releaseoperation

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/previewruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) ConfigurePreviewRuntimeConfiguration(
	store gitpreviewpolicy.Reader,
	values previewruntime.Values,
) error {
	configuration, err := previewruntime.NewMaterializer(store, values)
	if err != nil {
		return err
	}
	service.previewRuntime = configuration
	return nil
}

func (service *Service) previewReleaseFiles(ctx context.Context, work workqueue.View,
	projection environmentprojection.EnvironmentComposeProjection,
) ([]taskmaterialization.Record, error) {
	if work.Task.Task.Action != workexecution.ActionDeploy {
		return nil, nil
	}
	forward, err := service.queue.PreviewForwardConditions(ctx, work.Task.Task, work.ReadRevision)
	if err != nil || len(forward) == 0 {
		return nil, err
	}
	if service.previewRuntime == nil {
		return nil, errs.New(errs.KindStateConflict, "Preview runtime configuration authority is unavailable")
	}
	return service.previewRuntime.Prepare(ctx, work, projection, forward)
}
