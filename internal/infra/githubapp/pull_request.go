package githubapp

import (
	"context"
	"net/http"
	"net/url"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const PullRequestDiscoveryPageSize = 8

// OpenPullRequestNumbers returns discovery hints. A number or its absence
// never authorizes a preview transition.
func (client *Client) OpenPullRequestNumbers(
	ctx context.Context,
	scope Scope,
	base string,
	page int,
) ([]int64, bool, error) {
	if !validRef(base) || page <= 0 || page > 1000 {
		return nil, false, errs.New(errs.KindValidationFailed, "GitHub pull request discovery scope is invalid")
	}
	access, err := client.scopedInstallation(
		ctx,
		scope,
		installationPermissions{Metadata: "read", PullRequests: "read"},
	)
	if err != nil {
		return nil, false, err
	}
	query := url.Values{"state": {"open"}, "base": {base}, "sort": {"updated"},
		"direction": {"desc"}, "page": {id(int64(page))}, "per_page": {id(PullRequestDiscoveryPageSize)}}
	var rows []struct {
		Number int64 `json:"number"`
	}
	if err := client.requestJSON(ctx, http.MethodGet, access.path()+"/pulls?"+query.Encode(), access.token, nil, http.StatusOK, &rows); err != nil {
		return nil, false, err
	}
	if len(rows) > PullRequestDiscoveryPageSize {
		return nil, false, errs.New(
			errs.KindStateConflict,
			"GitHub returned too many pull request discovery candidates",
		)
	}
	numbers := make([]int64, 0, len(rows))
	seen := make(map[int64]struct{}, len(rows))
	for _, row := range rows {
		if _, duplicate := seen[row.Number]; duplicate || row.Number <= 0 {
			return nil, false, errs.New(errs.KindStateConflict, "GitHub pull request discovery identity is invalid")
		}
		seen[row.Number] = struct{}{}
		numbers = append(numbers, row.Number)
	}
	return numbers, len(rows) == PullRequestDiscoveryPageSize && page < 1000, nil
}

// PullRequest is the live source of a preview for a single allowed repository.
// State is either "open" or "closed" as reported by GitHub.
type PullRequest struct {
	Number           int64
	BaseRepositoryID int64
	HeadRepositoryID int64
	BaseRef          string
	HeadRef          string
	HeadSHA          string
	State            string
}

type pullRequestRef struct {
	Ref        string `json:"ref"`
	SHA        string `json:"sha"`
	Repository struct {
		ID int64 `json:"id"`
	} `json:"repo"`
}

type pullRequestRecord struct {
	Number int64          `json:"number"`
	State  string         `json:"state"`
	Head   pullRequestRef `json:"head"`
	Base   pullRequestRef `json:"base"`
}

// ObservePullRequest proves the exact base repository and PR number. A closed
// result can omit its head. An open fork result carries no dispatchable SHA.
func (client *Client) ObservePullRequest(ctx context.Context, scope Scope, number int64) (PullRequest, error) {
	access, err := client.pullRequestAccess(ctx, scope, number)
	if err != nil {
		return PullRequest{}, err
	}
	if access.repo.Archived || access.repo.Disabled {
		return PullRequest{}, errs.New(errs.KindStateConflict, "GitHub repository is archived or disabled")
	}
	result, err := client.readPullRequest(ctx, access, number)
	if err != nil {
		return PullRequest{}, err
	}
	observation := PullRequest{Number: number, BaseRepositoryID: scope.RepositoryID, State: result.State}
	if result.State == "closed" {
		return observation, nil
	}
	if !validRef(result.Base.Ref) || result.Head.Repository.ID < 0 {
		return PullRequest{}, errs.New(errs.KindStateConflict, "GitHub returned invalid pull request ownership")
	}
	observation.BaseRef, observation.HeadRepositoryID = result.Base.Ref, result.Head.Repository.ID
	if observation.HeadRepositoryID != scope.RepositoryID {
		return observation, nil
	}
	if !validRef(result.Head.Ref) || !commitPattern.MatchString(result.Head.SHA) ||
		result.Head.SHA == "0000000000000000000000000000000000000000" {
		return PullRequest{}, errs.New(errs.KindStateConflict, "GitHub returned invalid pull request source metadata")
	}
	observation.HeadRef, observation.HeadSHA = result.Head.Ref, result.Head.SHA
	return observation, nil
}

// PullRequest reads current GitHub metadata through a read-only installation
// token restricted to the authorized repository. A webhook is only a wake-up
// signal and never supplies source authority.
func (client *Client) PullRequest(
	ctx context.Context,
	scope Scope,
	number int64,
	allowedBaseRef string,
) (PullRequest, error) {
	if !validRef(allowedBaseRef) {
		return PullRequest{}, errs.New(
			errs.KindValidationFailed,
			"GitHub pull request and allowed base branch are required",
		)
	}
	access, err := client.pullRequestAccess(ctx, scope, number)
	if err != nil {
		return PullRequest{}, err
	}
	if access.repo.Archived || access.repo.Disabled {
		return PullRequest{}, errs.New(errs.KindStateConflict, "GitHub repository is archived or disabled")
	}
	result, err := client.readPullRequest(ctx, access, number)
	if err != nil {
		return PullRequest{}, err
	}
	if result.Head.Repository.ID != scope.RepositoryID || result.Base.Ref != allowedBaseRef {
		return PullRequest{}, errs.New(
			errs.KindScopeUnauthorized,
			"GitHub pull request must have both branches in the selected repository and target the allowed base branch",
		)
	}
	if !validRef(result.Head.Ref) || !commitPattern.MatchString(result.Head.SHA) ||
		result.Head.SHA == "0000000000000000000000000000000000000000" {
		return PullRequest{}, errs.New(errs.KindStateConflict, "GitHub returned invalid pull request source metadata")
	}
	return PullRequest{
		Number: result.Number, BaseRepositoryID: result.Base.Repository.ID, HeadRepositoryID: result.Head.Repository.ID,
		BaseRef: result.Base.Ref, HeadRef: result.Head.Ref, HeadSHA: result.Head.SHA, State: result.State,
	}, nil
}

// VerifyPullRequestClosed proves that the exact PR in the authorized base
// repository is closed. Use this only to revoke an existing preview bound to
// that PR. GitHub may omit the head after closure, so this proof exposes no
// source metadata and cannot authorize a build.
func (client *Client) VerifyPullRequestClosed(ctx context.Context, scope Scope, number int64) error {
	access, err := client.pullRequestAccess(ctx, scope, number)
	if err != nil {
		return err
	}
	result, err := client.readPullRequest(ctx, access, number)
	if err != nil {
		return err
	}
	if result.State != "closed" {
		return errs.New(errs.KindStateConflict, "GitHub pull request is still open")
	}
	return nil
}

func (client *Client) pullRequestAccess(ctx context.Context, scope Scope, number int64) (installation, error) {
	if number <= 0 {
		return installation{}, errs.New(errs.KindValidationFailed, "GitHub pull request number is required")
	}
	return client.scopedInstallation(ctx, scope, installationPermissions{Metadata: "read", PullRequests: "read"})
}

func (client *Client) readPullRequest(
	ctx context.Context,
	access installation,
	number int64,
) (pullRequestRecord, error) {
	var result pullRequestRecord
	if err := client.requestJSON(ctx, http.MethodGet, access.path()+"/pulls/"+id(number), access.token, nil,
		http.StatusOK, &result); err != nil {
		return pullRequestRecord{}, err
	}
	if result.Number != number {
		return pullRequestRecord{}, errs.New(errs.KindStateConflict, "GitHub returned a different pull request")
	}
	if result.Base.Repository.ID != access.scope.RepositoryID {
		return pullRequestRecord{}, errs.New(
			errs.KindScopeUnauthorized,
			"GitHub pull request is in a different repository",
		)
	}
	if result.State != "open" && result.State != "closed" {
		return pullRequestRecord{}, errs.New(errs.KindStateConflict, "GitHub returned an unknown pull request state")
	}
	return result, nil
}
