package gitdeliveryoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// ConfigurePreviewWorker uses the same scoped App credentials and persistent
// wake queue as the existing signed GitHub webhook intake.
func (operator *Operator) ConfigurePreviewWorker(
	provisioner gitpreview.Provisioner,
	serving gitpreviewdelivery.Serving,
	capture gitpreviewdelivery.CaptureTarget,
	hostnames gitpreview.Hostnames,
	tasks *workqueue.Repository,
	admission interface {
		CheckMutation(context.Context, string) error
	},
) (*gitpreview.Worker, error) {
	states, err := gitpreview.NewRepository(operator.store)
	if err != nil {
		return nil, err
	}
	delivery, err := gitpreviewdelivery.New(states, operator.delivery, serving, capture)
	if err != nil {
		return nil, err
	}
	policies, err := gitpreviewpolicy.NewRepository(operator.store, operator.connections)
	if err != nil {
		return nil, err
	}
	provider, err := gitpreview.NewGitHubReader(operator.connections)
	if err != nil {
		return nil, err
	}
	authority, err := gitpreview.NewPolicyCapture(policies)
	if err != nil {
		return nil, err
	}
	lifecycle, err := gitpreview.NewCoordinator(states, authority, provisioner, delivery, hostnames, tasks)
	if err != nil {
		return nil, err
	}
	worker, err := gitpreview.NewWorker(states, policies, provider, operator.delivery, lifecycle, admission)
	if err != nil {
		return nil, err
	}
	operator.SetPullRequestWakeAdmission(worker.AdmitWake)
	return worker, nil
}

func (operator *Operator) PreviewCurrentAt(ctx context.Context, owner gitdelivery.PreviewOwner, at int64) (
	gitdelivery.PreviewSnapshot, error,
) {
	return operator.delivery.PreviewCurrentAt(ctx, owner, at)
}
