package gitdelivery

import (
	"context"
	"slices"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func groupEnrollmentKey(id string) string { return root + "group-enrollments/" + id }

func (repository *Repository) groupEnrollmentAt(ctx context.Context, id string, at int64) (
	keyvalue.Condition, int64, error,
) {
	key := groupEnrollmentKey(id)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: at})
	if err != nil {
		return keyvalue.Condition{}, 0, err
	}
	if read == nil || read.ReadRevision != at || len(read.Values) != 1 {
		return keyvalue.Condition{}, 0, groupChanged()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return condition(key, 0), 0, nil
	}
	source, err := strconv.ParseInt(string(value.Value), 10, 64)
	if err != nil || value.Key != key || source <= 0 || value.ModRevision <= source || value.ModRevision > at {
		return keyvalue.Condition{}, 0, groupChanged()
	}
	return condition(key, value.ModRevision), source, nil
}

// BeginGroupMember creates its exact Run and immutable membership together.
// An existing standalone Run cannot be enrolled into a Group later.
func (service *Service) BeginGroupMember(
	ctx context.Context,
	groupRunID, serviceID, expectedCommit string,
) (Run, error) {
	return service.beginGroupMember(ctx, groupRunID, serviceID, expectedCommit, 0)
}

func (service *Service) beginGroupMember(ctx context.Context, groupRunID, serviceID, expectedCommit string,
	expectedBinding int64,
) (Run, error) {
	if ids.Validate(ids.KindOperation, groupRunID) != nil || ids.Validate(ids.KindService, serviceID) != nil ||
		expectedCommit != "" && !commitPattern.MatchString(expectedCommit) {
		return Run{}, errs.New(errs.KindValidationFailed, "invalid Git Group member request")
	}
	repository := service.repository
	group, sourceRevision, _, err := repository.readGroupRun(ctx, groupRunID)
	if err != nil {
		return Run{}, err
	}
	if group == nil {
		return Run{}, groupChanged()
	}
	index := slices.IndexFunc(group.Members, func(member GroupRunMember) bool { return member.ServiceID == serviceID })
	if index < 0 {
		return Run{}, groupChanged()
	}
	expected := group.membership(index)
	input := StartInput{IdempotencyKey: expected.Member.RunID, ExpectedCommit: expectedCommit, groupRunID: group.ID}
	captured, err := repository.admission(ctx, serviceID, input)
	if err != nil {
		return Run{}, err
	}
	if captured.replay != nil {
		view, err := repository.run(ctx, expected.Member.RunID)
		if err != nil {
			return Run{}, err
		}
		if captured.replay.ID != expected.Member.RunID || view.group == nil || *view.group != expected ||
			expectedBinding != 0 && view.run.BindingRevision != expectedBinding {
			return Run{}, groupChanged()
		}
		return view.run, nil
	}
	if captured.lock != 0 {
		return Run{}, errs.New(errs.KindResourceInUse, "the previous Git deployment is still activating")
	}
	if expectedBinding != 0 && captured.binding.Revision != expectedBinding {
		return Run{}, groupChanged()
	}
	return service.beginWithID(ctx, captured, input, expected.Member.RunID, []RunEffects{func(run Run) (
		[]keyvalue.Condition, []keyvalue.Mutation, error,
	) {
		if expectedBinding != 0 {
			if err := service.checkGroupMutation(ctx); err != nil {
				return nil, nil, err
			}
		}
		if runScope(run) != group.Scope || run.Binding.ServiceID != expected.Member.ServiceID || run.Placement.Remote ||
			run.Placement.HostID != group.HostID {
			return nil, nil, groupChanged()
		}
		encoded, err := recordcodec.Encode(groupMemberKind, expected)
		if err != nil {
			return nil, nil, err
		}
		key := groupMemberKey(run.ID)
		guards := append(group.authority(), condition(groupRunKey(group.ID), sourceRevision),
			condition(groupEnrollmentKey(group.ID), 0), condition(groupStopKey(group.ID), 0), condition(key, 0))
		return guards, []keyvalue.Mutation{put(key, encoded)}, nil
	}})
}

// SealGroupEnrollment opens grouped builds once every prebound Run exists.
// Individual dispatch and final native admission still recheck current intent.
func (service *Service) SealGroupEnrollment(ctx context.Context, groupRunID string) error {
	if ids.Validate(ids.KindOperation, groupRunID) != nil {
		return groupChanged()
	}
	repository := service.repository
	group, sourceRevision, at, err := repository.readGroupRun(ctx, groupRunID)
	if err != nil {
		return err
	}
	if group == nil {
		return groupChanged()
	}
	enrollment, source, err := repository.groupEnrollmentAt(ctx, groupRunID, at)
	if err != nil {
		return err
	}
	if enrollment.ModRevision != 0 {
		if source != sourceRevision {
			return groupChanged()
		}
		return nil
	}
	guards := append(group.authority(), condition(groupRunKey(group.ID), sourceRevision),
		condition(groupEnrollmentKey(group.ID), 0), condition(groupStopKey(group.ID), 0))
	for index, member := range group.Members {
		view, err := repository.runAt(ctx, member.RunID, at)
		if err != nil {
			return err
		}
		prebound := view.group != nil && *view.group == group.membership(index) &&
			view.groupRevision > sourceRevision && view.groupRevision == view.placementRevision
		if !matchesGroupRunMember(*group, member, view) || !prebound || view.run.Phase != Queued {
			return groupChanged()
		}
		guards = append(guards, condition(groupMemberKey(member.RunID), view.groupRevision))
	}
	return repository.commitGroupOwnership(ctx, *group, guards, []keyvalue.Mutation{
		put(groupEnrollmentKey(group.ID), []byte(strconv.FormatInt(sourceRevision, 10))),
	})
}
