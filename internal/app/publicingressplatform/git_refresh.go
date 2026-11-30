package publicingressplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/blueprintrelease"
	"github.com/AlanD20/groundplane/internal/controller/publicingressauthority"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type gitEdgeInputs struct {
	queue   *workqueue.Repository
	refresh *publicingressoperator.GitRefreshInputs
	prune   *publicingressoperator.GitRefreshPruneInputs
}

func (inputs *gitEdgeInputs) Prepare(ctx context.Context, taskID, workID string) error {
	task, _, err := inputs.queue.ReadTask(ctx, taskID, 0)
	if err != nil {
		return err
	}
	if workID == workexecution.GitRefreshPruneWorkID(task.Task) {
		return inputs.prune.Prepare(ctx, taskID, workID)
	}
	return inputs.refresh.Prepare(ctx, taskID, workID)
}

func newGitRefreshInputs(queue *workqueue.Repository, ledger *etcd.ReleaseLedger, store keyvalue.Store,
	authority *publicingressauthority.Authority, observer publicingressauthority.GitRefreshEdgeObserver,
	gitForward blueprintrelease.GitForwardAuthority,
) (*publicingressoperator.GitRefreshInputs, error) {
	return publicingressoperator.NewGitRefreshInputs(
		queue,
		ledger,
		store,
		func(ctx context.Context, view workqueue.View,
			preparation etcd.DirectReleasePreparation, state storage.State, candidate ingressexecution.Receipt,
			origins []keyvalue.Versioned[privateorigin.Plan],
		) (ingressexecution.PrivateEdgeUpdate, []keyvalue.Condition, error) {
			if gitForward == nil || preparation.GitRefresh == nil {
				return ingressexecution.PrivateEdgeUpdate{}, nil,
					errs.New(errs.KindStateConflict, "Git ingress has no forward authorization owner")
			}
			conditions, err := gitForward(
				ctx,
				view.Task.Task,
				*preparation.GitRefresh,
				preparation.Intent,
				view.ReadRevision,
			)
			if err != nil {
				return ingressexecution.PrivateEdgeUpdate{}, nil, err
			}
			update, guards, err := authority.CaptureGitRefreshCandidate(
				ctx,
				view,
				preparation,
				state,
				candidate,
				origins,
				observer,
			)
			return update, append(guards, conditions...), err
		},
	)
}
