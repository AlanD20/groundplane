package blueprintrelease

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type GitEdgeProcessObserver func(context.Context, ingressexecution.PrivateEdgePublication) ([16]byte, error)

func (service *Service) ConfigureGitEdgeProcess(observer GitEdgeProcessObserver) {
	service.gitEdge = observer
}

// PrepareForwardStart is the forward branch of Release start authorization.
// Recovery uses captured restoration authority, never current desired-head
// comparisons. The dispatcher commits these comparisons with the start receipt.
func (service *Service) PrepareForwardStart(ctx context.Context, view workqueue.ResumeView) (workqueue.Change, error) {
	if service == nil || service.ledger == nil {
		return workqueue.Change{}, errs.New(errs.KindInternal, "Blueprint Release start is not configured")
	}
	sources, err := service.ledger.LoadReleaseStartSources(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(sources.Rollout.Record.CandidateArtifact)
	git, err := service.gitForwardConditions(ctx, view.Work, sources)
	if err != nil {
		return workqueue.Change{}, err
	}
	if err := service.verifyGitEdgeProcess(ctx, sources.GitRefresh); err != nil {
		return workqueue.Change{}, err
	}
	artifact, err := releaserender.OpenReleaseCandidateArtifact(sources.Rollout.Record)
	if err != nil {
		return workqueue.Change{}, err
	}
	storage, err := service.ledger.PostgresPatchConditions(
		ctx,
		artifact,
		view.Work.Item.Item.TargetID,
		view.Work.ReadRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: append(append(sources.Conditions, storage...), git...)}, nil
}

func (service *Service) verifyGitEdgeProcess(ctx context.Context, refresh *etcd.DirectReleaseGitRefresh) error {
	if refresh == nil {
		return nil
	}
	if service.gitEdge == nil {
		return errs.New(errs.KindStateConflict, "Git Release requires a live probe of the reserved public edge")
	}
	for _, route := range refresh.Reservation.Routes {
		process, err := service.gitEdge(ctx, route.Binding)
		if err != nil {
			return err
		}
		if process != refresh.Reservation.Process {
			return errs.New(errs.KindStateConflict, "Git Release public edge process changed before Start")
		}
	}
	return nil
}
