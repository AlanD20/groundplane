package gitdeliveryplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (runtime *Runtime) AuthorizeGitForward(ctx context.Context, task workexecution.Task,
	refresh etcd.DirectReleaseGitRefresh, intent release.Intent, revision int64,
) ([]keyvalue.Condition, error) {
	hold := refresh.Reservation
	image := intent.CandidateWorkload.RequestedReference
	serviceID, runID, err := remotefetch.ParseGitReference(image)
	if err != nil || runtime.Operator == nil || task.Action != workexecution.ActionDeploy || len(task.After) != 1 ||
		intent.OriginatingTaskID != task.ID || intent.PriorServingReleaseID != hold.SourceReleaseID ||
		serviceID != hold.ServiceID || task.TargetID != serviceID || task.Scope.EnvironmentID != hold.EnvironmentID {
		return nil, errs.New(
			errs.KindStateConflict,
			"Git forward Work differs from its captured Release and deployment",
		)
	}
	return runtime.Operator.AuthorizeManagedDeploy(ctx, gitdelivery.ManagedDeployAuthority{
		Target: gitdelivery.Target{
			TenantID: task.Scope.TenantID, ProjectID: task.Scope.ProjectID,
			EnvironmentID: task.Scope.EnvironmentID, ServiceID: serviceID,
		},
		Placement: gitdelivery.Placement{
			HostID: hold.SourceHostID, ServingReleaseID: hold.SourceReleaseID, Remote: true,
		},
		RequestID: runID, TaskID: task.ID, FetchTaskID: task.After[0], Image: image,
	}, revision)
}
