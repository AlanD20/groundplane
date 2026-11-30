package gitreleasebridge

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// DeployGroup submits the verified aggregate run through the Controller-only
// Release Group admission path. Individual member Fetch receipts remain scoped
// to the member and its build request.
func (service *Service) DeployGroup(ctx context.Context, input releaseoperation.GitGroupDeployInput,
	fence keyvalue.Condition, authority []keyvalue.Condition,
) (string, error) {
	captured, _, err := service.DeployGroupReceipt(ctx, input)
	if err != nil || captured != "" {
		return captured, err
	}
	for _, member := range input.Members {
		memberID, requestID, err := remotefetch.ParseGitReference(member.Image)
		if err != nil || memberID != member.ServiceID {
			return "", errs.New(errs.KindValidationFailed, "Git Group member image is outside the captured request")
		}
		receipt, _, err := service.images.ReadServiceFetchReceipt(ctx, memberID, member.Image,
			"git.fetch."+requestID, input.Scope)
		if err != nil {
			return "", err
		}
		if receipt == nil {
			return "", errs.New(errs.KindStateConflict, "Git Group member has no exact native image Fetch receipt")
		}
		taskID, err := acceptedTaskID(*receipt)
		if err != nil {
			return "", err
		}
		if taskID != member.FetchTaskID {
			return "", errs.New(errs.KindStateConflict, "Git Group image Fetch receipt belongs to another Task")
		}
	}
	response, err := service.releases.DeployReleaseGroupForGitGuarded(ctx, input, fence, authority)
	if err != nil {
		return "", err
	}
	return acceptedTaskID(response)
}

func (service *Service) DeployGroupReceipt(ctx context.Context,
	input releaseoperation.GitGroupDeployInput,
) (string, keyvalue.Condition, error) {
	response, absent, err := service.releases.ReadDeployReleaseGroupForGitReceipt(ctx, input)
	if err != nil || response == nil {
		return "", absent, err
	}
	taskID, err := acceptedTaskID(*response)
	return taskID, keyvalue.Condition{}, err
}
