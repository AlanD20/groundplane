package gitdeliveryoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/core/release"
	api "github.com/AlanD20/groundplane/pkg/api"
)

func (operator *Operator) ReadReleaseGitProvenance(
	ctx context.Context,
	intent release.Intent,
	revision int64,
) (*api.ReleaseGitProvenance, error) {
	result, err := operator.delivery.ReadReleaseProvenance(ctx, intent, revision)
	if err != nil || result == nil {
		return nil, err
	}
	return &api.ReleaseGitProvenance{
		RunID: result.RunID, Commit: result.Commit, GitHubURL: result.GitHubURL,
		ImageDigest: result.ImageDigest, FetchTaskID: result.FetchTaskID, DeployTaskID: result.DeployTaskID,
		GroupID: result.GroupID, GroupRunID: result.GroupRunID,
	}, nil
}
