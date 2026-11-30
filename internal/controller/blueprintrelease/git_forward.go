package blueprintrelease

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type GitForwardAuthority func(context.Context, workexecution.Task, etcd.DirectReleaseGitRefresh, release.Intent, int64) (
	[]keyvalue.Condition, error,
)

func (service *Service) ConfigureGitForwardAuthority(authorize GitForwardAuthority) {
	service.gitForward = authorize
}

func (service *Service) gitForwardConditions(
	ctx context.Context,
	view workqueue.View,
	sources etcd.ReleaseWorkSources,
) (
	[]keyvalue.Condition, error,
) {
	if sources.GitRefresh == nil {
		return nil, nil
	}
	if service.gitForward == nil {
		return nil, errs.New(errs.KindStateConflict, "Git Release has no forward authorization owner")
	}
	return service.gitForward(ctx, view.Task.Task, *sources.GitRefresh, sources.Intent, view.ReadRevision)
}
