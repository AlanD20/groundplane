package gitpreviewstatus

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/pkg/api"
)

// DeliveryReader reads the current Git Run bound to one exact Preview owner.
type DeliveryReader interface {
	PreviewCurrentAt(context.Context, gitdelivery.PreviewOwner, int64) (gitdelivery.PreviewSnapshot, error)
}

// WithDelivery returns a read service that also projects matching native Git
// deployment progress. Install it at application composition.
func (service *Service) WithDelivery(reader DeliveryReader) *Service {
	configured := *service
	configured.delivery = reader
	return &configured
}

func (service *Service) attachDelivery(
	ctx context.Context, status *api.ProjectPreviewStatus, state gitpreview.State, at int64,
) error {
	if service.delivery == nil || state.ServiceID == "" || state.Phase != gitpreview.PhaseOpen {
		return nil
	}
	identity := state.Identity
	owner := gitdelivery.PreviewOwner{
		PreviewID: identity.PreviewID(), Generation: state.Generation,
		Target: gitdelivery.Target{TenantID: identity.TenantID, ProjectID: identity.ProjectID,
			EnvironmentID: state.EnvironmentID, ServiceID: state.ServiceID},
	}
	view, err := service.delivery.PreviewCurrentAt(ctx, owner, at)
	if err != nil || view.Run.ID == "" {
		return err
	}
	if !matchesDeliveryOwner(state, owner, view) {
		return inconsistent()
	}
	if view.Source.HeadRevision != state.HeadRevision {
		return nil
	}
	if view.Source.Commit != state.HeadSHA {
		return inconsistent()
	}
	run := view.Run
	if run.DeployTaskID != "" {
		task, err := service.readTask(ctx, run.DeployTaskID, at, taskOwner{
			action: workexecution.ActionDeploy, target: state.ServiceID, scope: environmentScope(state),
		})
		if err != nil {
			return err
		}
		if task.Task.ID != "" && (task.Task.AcceptedIntent == nil || run.FetchTaskID == "" ||
			len(task.Task.After) != 1 || task.Task.After[0] != run.FetchTaskID) {
			return inconsistent()
		}
		addTask(status, gitpreview.StageRelease, task)
	}
	if status.Stage != string(gitpreview.StageRelease) {
		return nil
	}
	switch run.Phase {
	case gitdelivery.Failed, gitdelivery.Attention, gitdelivery.Superseded:
		status.StageStatus = stageFailed
	case gitdelivery.Succeeded:
		status.Stage, status.StageStatus = string(gitpreview.StagePublishHostname), stagePending
	}
	return nil
}

func matchesDeliveryOwner(
	state gitpreview.State,
	owner gitdelivery.PreviewOwner,
	view gitdelivery.PreviewSnapshot,
) bool {
	binding, identity := view.Run.Binding, state.Identity
	return view.Source.Owner == owner && binding.Target == owner.Target &&
		view.Source.HeadRevision > 0 && view.Source.HeadRevision <= state.HeadRevision && view.Source.Commit == view.Run.Commit &&
		binding.ConnectionID == identity.ConnectionID && binding.ConnectionScopeKind == identity.Connection.Kind &&
		binding.ConnectionScopeID == identity.Connection.ID && binding.ConnectionGeneration > 0 &&
		uint64(binding.ConnectionGeneration) == state.ConnectionGeneration &&
		binding.InstallationID == identity.InstallationID && binding.RepositoryID == identity.RepositoryID
}
