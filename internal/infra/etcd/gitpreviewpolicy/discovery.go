package gitpreviewpolicy

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ListProjects returns bounded candidates only. Workers resolve a fresh
// policy and its transaction conditions for each actual observation.
func (repository *Repository) ListProjects(ctx context.Context, after string, limit int64) ([]string, string, error) {
	if limit < 1 || limit > 16 || (after != "" && ids.Validate(ids.KindProject, after) != nil) {
		return nil, "", errs.New(errs.KindValidationFailed, "Preview policy discovery cursor or limit is invalid")
	}
	request := keyvalue.RangeRequest{Prefix: policyPrefix, Limit: limit}
	if after != "" {
		request.StartExclusive = PolicyKey(after)
	}
	page, err := repository.store.Range(ctx, request)
	if err != nil {
		return nil, "", err
	}
	if page == nil || page.ReadRevision <= 0 || int64(len(page.Values)) > limit ||
		(page.More && len(page.Values) == 0) {
		return nil, "", corrupt()
	}
	projects := make([]string, 0, len(page.Values))
	for _, row := range page.Values {
		id, inside := strings.CutPrefix(row.Key, policyPrefix)
		if !inside || id <= after || ids.Validate(ids.KindProject, id) != nil {
			return nil, "", corrupt()
		}
		projects = append(projects, id)
		after = id
	}
	if !page.More {
		after = ""
	}
	return projects, after, nil
}
