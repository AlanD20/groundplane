package gitpreview

import (
	"context"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type GitHubReader struct{ connections *githubconnection.Repository }

func NewGitHubReader(connections *githubconnection.Repository) (*GitHubReader, error) {
	if connections == nil {
		return nil, errs.New(errs.KindInternal, "PR preview GitHub connections are required")
	}
	return &GitHubReader{connections: connections}, nil
}

func (reader *GitHubReader) Observe(
	ctx context.Context,
	source policy.Source,
	number int64,
) (githubapp.PullRequest, error) {
	var observation githubapp.PullRequest
	err := reader.withRepository(ctx, source, func(client *githubapp.Client, scope githubapp.Scope) error {
		var err error
		observation, err = client.ObservePullRequest(ctx, scope, number)
		return err
	})
	return observation, err
}

func (reader *GitHubReader) Discover(
	ctx context.Context,
	source policy.Source,
	base string,
	page int,
) ([]int64, bool, error) {
	var candidates []int64
	var more bool
	err := reader.withRepository(ctx, source, func(client *githubapp.Client, scope githubapp.Scope) error {
		var err error
		candidates, more, err = client.OpenPullRequestNumbers(ctx, scope, base, page)
		return err
	})
	return candidates, more, err
}

func (reader *GitHubReader) withRepository(
	ctx context.Context,
	source policy.Source,
	use func(*githubapp.Client, githubapp.Scope) error,
) error {
	if err := source.Validate(); err != nil {
		return err
	}
	owner := githubconnection.Scope{Kind: source.ScopeKind, ID: source.ScopeID}
	return reader.connections.WithCredentials(ctx, owner, source.ConnectionID, source.Generation,
		func(connection githubconnection.Connection, credentials githubconnection.Credentials) error {
			if connection.InstallationID != source.InstallationID {
				return errs.New(errs.KindScopeUnauthorized, "GitHub installation is outside the PR preview source")
			}
			client, err := githubapp.New(connection.AppID, credentials.PrivateKeyPEM)
			if err != nil {
				return err
			}
			return use(
				client,
				githubapp.Scope{InstallationID: source.InstallationID, RepositoryID: source.RepositoryID},
			)
		})
}
