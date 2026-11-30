package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type groupSeedAuthority interface {
	GroupSeedAuthorityAt(context.Context, GroupRun, int64) ([]keyvalue.Condition, error)
}

type groupStart struct {
	group              GroupRun
	sourceRevision     int64
	enrollmentRevision int64
	readRevision       int64
	writerGeneration   uint64
	guards             []keyvalue.Condition
	missingMarkers     []gitgroupauthority.Scope
}

func (service *Service) prepareGroupStart(ctx context.Context, id string) (groupStart, error) {
	start, err := service.readGroupStart(ctx, id)
	if err != nil || len(start.missingMarkers) == 0 {
		return start, err
	}
	if err := service.seedGroupMarkers(ctx, start); err != nil {
		return groupStart{}, err
	}
	// An owner may have won the same absence race. Always reopen the full
	// scope and writer before accepting any evidence, even after our own put.
	start, err = service.readGroupStart(ctx, id)
	if err != nil {
		return groupStart{}, err
	}
	if len(start.missingMarkers) != 0 {
		return groupStart{}, groupChanged()
	}
	return start, nil
}

func (service *Service) readGroupStart(ctx context.Context, id string) (groupStart, error) {
	group, sourceRevision, at, err := service.repository.readGroupRun(ctx, id)
	if err != nil {
		return groupStart{}, err
	}
	if group == nil {
		return groupStart{}, errs.New(errs.KindRequestNotFound, "Git group Run does not exist")
	}
	enrollment, source, err := service.repository.groupEnrollmentAt(ctx, id, at)
	if err != nil {
		return groupStart{}, err
	}
	if enrollment.ModRevision == 0 || source != sourceRevision {
		return groupStart{}, groupChanged()
	}
	writer, authority, err := service.groupWriterAuthority(ctx, *group, at)
	if err != nil {
		return groupStart{}, err
	}
	var missing []gitgroupauthority.Scope
	for _, scope := range []gitgroupauthority.Scope{
		gitgroupauthority.Environment(group.Scope.EnvironmentID), gitgroupauthority.Tenant(group.Scope.TenantID),
	} {
		if slices.Contains(authority, condition(scope.Key(), 0)) {
			missing = append(missing, scope)
		}
	}
	guards := slices.Concat(group.authority(), []keyvalue.Condition{
		condition(groupRunKey(id), sourceRevision), enrollment,
	}, authority)
	return groupStart{group: *group, sourceRevision: sourceRevision, enrollmentRevision: enrollment.ModRevision,
		readRevision: at, writerGeneration: writer, guards: guards, missingMarkers: missing}, nil
}

func (service *Service) seedGroupMarkers(ctx context.Context, start groupStart) error {
	reader, ok := service.releases.(groupSeedAuthority)
	if !ok {
		return groupChanged()
	}
	scope, err := reader.GroupSeedAuthorityAt(ctx, start.group, start.readRevision)
	if err != nil {
		return err
	}
	if len(scope) == 0 {
		return groupChanged()
	}
	guards, err := exactGroupConditions(slices.Concat(start.guards, scope), start.readRevision)
	if err != nil {
		return err
	}
	writes, err := gitgroupauthority.AppendMutations(nil, start.missingMarkers...)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(writes)
	result, err := service.repository.store.Transact(ctx, guards, writes)
	keyvalue.ClearValues(result.FailureReads)
	return err
}
