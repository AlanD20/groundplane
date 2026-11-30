package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedFetchAuthority identifies a Git image Fetch admitted for a captured
// deployment placement. TaskID is supplied after native Fetch acceptance.
type ManagedFetchAuthority struct {
	Target    Target
	Placement Placement
	RequestID string
	TaskID    string
	Image     string
}

// AuthorizeManagedFetch checks the verified build, approval, current binding
// and connection against the same MVCC snapshot as native Fetch Work. The
// GitHub job and Runner were verified before the run entered FetchPending.
func (service *Service) AuthorizeManagedFetch(
	ctx context.Context, input ManagedFetchAuthority, at int64,
) ([]keyvalue.Condition, error) {
	if at <= 0 || (input.TaskID != "" && ids.Validate(ids.KindTask, input.TaskID) != nil) {
		return nil, managedFetchDenied()
	}
	view, err := service.managedFetchView(ctx, input.RequestID, at)
	if err != nil {
		return nil, err
	}
	run := view.run
	if run.Binding.Target != input.Target || run.Placement != input.Placement ||
		input.Image != run.ImageRepository()+"@"+run.ImageDigest ||
		(run.Phase == Fetching && input.TaskID != run.FetchTaskID) {
		return nil, managedFetchDenied()
	}
	guards, err := service.accessConditions(ctx, run.Binding, 0)
	if err != nil {
		return nil, err
	}
	preview, err := service.previewForward(ctx, run, at)
	if err != nil {
		return nil, err
	}
	guards = append(guards, preview...)
	guards = append(slices.Clone(guards),
		condition(runKey(run.ID), view.rev),
		condition(placementKey(run.ID), view.placementRevision),
		condition(headKey(run.Binding.ServiceID), view.head),
		condition(bindingKey(run.Binding.ServiceID), run.BindingRevision),
	)
	return service.repository.confirmAuthorityGuards(ctx, guards, at, managedFetchDenied())
}

func (service *Service) managedFetchView(ctx context.Context, requestID string, at int64) (runView, error) {
	if ids.Validate(ids.KindOperation, requestID) != nil {
		return runView{}, managedFetchDenied()
	}
	view, err := service.repository.runAt(ctx, requestID, at)
	if errs.IsNotFound(err) {
		return runView{}, managedFetchDenied()
	}
	if err != nil {
		return runView{}, err
	}
	run := view.run
	if !view.isLatest || view.head <= 0 || view.placementRevision <= 0 || !run.Placement.Remote ||
		(run.Phase != FetchPending && run.Phase != Fetching) || run.GitHubRunID <= 0 || run.GitHubRunAttempt <= 0 ||
		run.GitHubRunnerID <= 0 || !slices.Contains(run.EligibleRunners, run.GitHubRunnerID) ||
		!validDigest(run.ImageDigest) {
		return runView{}, managedFetchDenied()
	}
	return view, nil
}

func (repository *Repository) confirmAuthorityGuards(
	ctx context.Context, guards []keyvalue.Condition, at int64, mismatch error,
) ([]keyvalue.Condition, error) {
	unique := make([]keyvalue.Condition, 0, len(guards))
	keys := make([]string, 0, len(guards))
	seen := make(map[string]int64, len(guards))
	for _, guard := range guards {
		if guard.Key == "" || guard.Prefix || guard.ModRevision < 0 || guard.ModRevision > at {
			return nil, mismatch
		}
		if prior, seenKey := seen[guard.Key]; seenKey {
			if prior != guard.ModRevision {
				return nil, mismatch
			}
			continue
		}
		seen[guard.Key] = guard.ModRevision
		keys = append(keys, guard.Key)
		unique = append(unique, guard)
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: at})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != at || len(read.Values) != len(unique) {
		return nil, mismatch
	}
	defer keyvalue.ClearValues(read.Values)
	for index, value := range read.Values {
		if revision(value) != unique[index].ModRevision {
			return nil, mismatch
		}
	}
	return unique, nil
}

func managedFetchDenied() *errs.Error {
	return errs.New(errs.KindRequestForbidden, "managed Git image Fetch is not authorized")
}
