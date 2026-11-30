package gitdelivery

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReleaseProvenance links a sealed Release to its verified Git deployment.
type ReleaseProvenance struct {
	RunID        string
	Commit       string
	GitHubURL    string
	ImageDigest  string
	FetchTaskID  string
	DeployTaskID string
	GroupID      string
	GroupRunID   string
}

// ReadReleaseProvenance joins exact receipts at the Release read revision. A
// later manual deployment of the same pinned image has a different receipt.
func (service *Service) ReadReleaseProvenance(
	ctx context.Context,
	intent release.Intent,
	revision int64,
) (*ReleaseProvenance, error) {
	if revision <= 0 || intent.OperationKind != release.OperationDeploy ||
		intent.Workspace.Kind != release.WorkspaceTenant {
		return nil, nil
	}
	image := intent.CandidateWorkload.RequestedReference
	serviceID, runID, err := remotefetch.ParseGitReference(image)
	if err != nil || serviceID != intent.ServiceID {
		return nil, nil
	}
	view, err := service.repository.runAt(ctx, runID, revision)
	if errors.Is(err, errs.New(errs.KindRequestNotFound, "")) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	run := view.run
	if run.Phase != Succeeded || run.ReleaseID != intent.ID || run.DeployTaskID != intent.OriginatingTaskID ||
		run.Binding.ServiceID != intent.ServiceID || run.Binding.TenantID != intent.Workspace.TenantID ||
		run.Binding.ProjectID != intent.Workspace.ProjectID || run.Binding.EnvironmentID != intent.EnvironmentID ||
		run.Binding.EnvironmentID != intent.Workspace.EnvironmentID || run.ImageRepository()+"@"+run.ImageDigest != image {
		return nil, nil
	}
	result := &ReleaseProvenance{
		RunID: run.ID, Commit: run.Commit, GitHubURL: workflowURL(run.GitHubURL, run.GitHubRunID),
		ImageDigest: run.ImageDigest, FetchTaskID: run.FetchTaskID, DeployTaskID: run.DeployTaskID,
	}
	if intent.GroupOperationID == "" && view.group == nil && intent.GroupMemberOrdinal == 0 {
		return result, nil
	}
	member := view.group
	if intent.GroupOperationID == "" || member == nil || member.Ordinal <= 0 ||
		member.Ordinal != int(intent.GroupMemberOrdinal) || member.Scope != runScope(run) ||
		member.Member != (GroupRunMember{ServiceID: intent.ServiceID, RunID: run.ID}) {
		return nil, nil
	}
	execution, _, _, err := service.repository.groupExecutionAt(ctx, member.GroupRunID, revision)
	if err != nil {
		return nil, err
	}
	index := member.Ordinal - 1
	if execution == nil || execution.Group.Scope != member.Scope ||
		execution.DeployTaskID != intent.OriginatingTaskID ||
		index >= len(execution.Sources) ||
		index >= len(execution.ReleaseIDs) ||
		execution.ReleaseIDs[index] != intent.ID {
		return nil, nil
	}
	source := execution.Sources[index]
	if source.GroupRunMember != member.Member || source.ExpectedCommit != run.Commit ||
		source.BindingRevision != run.BindingRevision {
		return nil, nil
	}
	result.GroupID, result.GroupRunID = execution.Group.GroupID, execution.Group.ID
	return result, nil
}
