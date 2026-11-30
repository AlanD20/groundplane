package githubapp

import (
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// VerifyPreviewSource proves the exact installed repository can read pull
// requests and contains the configured base branch.
func (client *Client) VerifyPreviewSource(ctx context.Context, scope Scope, branch string) error {
	if !validRef(branch) {
		return errs.New(errs.KindValidationFailed, "Select a valid GitHub pull-request base branch")
	}
	access, err := client.scopedInstallation(
		ctx,
		scope,
		installationPermissions{Metadata: "read", PullRequests: "read"},
	)
	if err != nil {
		return err
	}
	if access.repo.Archived || access.repo.Disabled {
		return errs.New(errs.KindStateConflict, "GitHub repository is archived or disabled")
	}
	_, err = client.ResolveBranch(ctx, scope, branch)
	return err
}
