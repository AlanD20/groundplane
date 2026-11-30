package releaseoperation

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/core/releasegroup"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) prepareAcceptedGroupDeploy(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	_ int64,
	_ time.Time,
	request domain.GroupDeployInput,
) (taskdependencies.Prepared, error) {
	ctx = imagefence.WithScope(ctx)
	scope, err := service.ledger.LoadPlanningScope(ctx, task.Task.Scope.EnvironmentID)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	group, err := service.groups.GetAtRevision(ctx, task.Task.TargetID, scope.ReadRevision)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	images, err := selectGroupDeployImages(group.Group, request.Tag, nil)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	planning, err := service.ledger.LoadPlanningServices(ctx, scope, group.Group.Order)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	candidates := make([]releaseCandidateInput, len(planning))
	for index := range planning {
		candidates[index], err = service.deployCandidate(
			ctx,
			scope,
			planning[index],
			images[index].tag,
			"",
			domain.OnFailure(group.Group.OnFailure),
			images[index].reference,
		)
		if err != nil {
			return taskdependencies.Prepared{}, err
		}
	}
	return service.prepareGroupWork(ctx, scope, group, candidates, task)
}

type groupDeployImage struct {
	tag       string
	reference string
}

// selectGroupDeployImages preserves the public shared-tag selection and
// translates a protected exact-image selection in declared Group order. A nil
// slice selects the shared-tag path. A non-nil slice must cover every member.
func selectGroupDeployImages(group releasegroup.Group, requestedTag string,
	members []releasegroup.MemberImage,
) ([]groupDeployImage, error) {
	if members != nil {
		if requestedTag != "" {
			return nil, errs.New(
				errs.KindValidationFailed,
				"release group deploy must select a tag or exact member images",
			)
		}
		if err := releasegroup.ValidateMemberImages(group, members); err != nil {
			return nil, err
		}
		images := make([]groupDeployImage, len(members))
		for index, member := range members {
			images[index].reference = member.Reference
		}
		return images, nil
	}
	tag := requestedTag
	if tag == "" {
		tag = group.DefaultTag
	}
	if tag == "" {
		return nil, errs.New(errs.KindReleaseGroupTagRequired, "release group deploy requires a tag or group default")
	}
	images := make([]groupDeployImage, len(group.Order))
	for index := range images {
		images[index].tag = tag
	}
	return images, nil
}

func (service *Service) prepareAcceptedGroupRollback(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	_ int64,
	_ time.Time,
	request domain.GroupRollbackInput,
) (taskdependencies.Prepared, error) {
	ctx = imagefence.WithScope(ctx)
	selection, err := service.selectGroupRollback(
		ctx,
		task.Task.Scope.EnvironmentID,
		task.Task.TargetID,
		request.Tag,
		request.PreviewRevision,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	return service.prepareGroupWork(ctx, selection.scope, selection.group, selection.candidates, task)
}
