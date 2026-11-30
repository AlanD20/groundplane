package gitdelivery

import (
	"context"
	"errors"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const groupActivationKind = "git-delivery-group-activation"

type GroupDeployMember struct {
	GroupRunMember
	FetchTaskID      string `json:"fetch_task_id"`
	Image            string `json:"image"`
	ConfigDigest     string `json:"config_digest"`
	ServingReleaseID string `json:"serving_release_id"`
}

type GroupDeployIntent struct {
	Group   GroupRun
	Members []GroupDeployMember
}

type GroupDeployAdmission struct {
	intent     GroupDeployIntent
	fence      keyvalue.Condition
	conditions []keyvalue.Condition
}

// NativeAuthority returns a copy of the sealed intent and the comparisons
// that must remain in the protected native Group admission transaction.
func (admission GroupDeployAdmission) NativeAuthority() (GroupDeployIntent, keyvalue.Condition, []keyvalue.Condition, error) {
	if admission.fence.ModRevision <= 0 || len(admission.conditions) == 0 {
		return GroupDeployIntent{}, keyvalue.Condition{}, nil, groupChanged()
	}
	intent := admission.intent
	intent.Group.Members = slices.Clone(intent.Group.Members)
	intent.Members = slices.Clone(intent.Members)
	return intent, admission.fence, slices.Clone(admission.conditions), nil
}

// GroupFetchVerifier reads the exact successful native Fetch and its verified
// image configuration at the requested revision. Its Task guard is mandatory.
type GroupFetchVerifier func(context.Context, TaskInput, int64) (configDigest string, guards []keyvalue.Condition, err error)

type groupNativeBridge interface {
	VerifyGroupFetchAt(context.Context, TaskInput, int64) (string, []keyvalue.Condition, error)
	SubmitGroupAdmission(context.Context, GroupDeployAdmission) (string, error)
	ReadGroupAdmissionReceipt(context.Context, GroupDeployIntent) (string, keyvalue.Condition, error)
}

// AdmitGroupDeploy resolves an already accepted native Task first. Fresh work
// requires the currently configured writer and a freshly sealed activation.
func (service *Service) AdmitGroupDeploy(ctx context.Context, groupRunID string) (string, error) {
	bridge, ok := service.releases.(groupNativeBridge)
	if !ok {
		return "", groupChanged()
	}
	intent, err := service.ReadGroupDeployIntent(ctx, groupRunID)
	if err == nil {
		task, _, err := bridge.ReadGroupAdmissionReceipt(ctx, intent)
		if err != nil || task != "" {
			return task, err
		}
	} else if !errors.Is(err, errs.New(errs.KindRequestNotFound, "")) {
		return "", err
	}
	prepared, err := service.PrepareGroupDeploy(ctx, groupRunID, bridge.VerifyGroupFetchAt)
	if err != nil {
		return "", err
	}
	return bridge.SubmitGroupAdmission(ctx, prepared)
}

type groupActivation struct {
	GroupRunID       string               `json:"group_run_id"`
	Members          []GroupDeployMember  `json:"members"`
	WriterGeneration uint64               `json:"writer_generation"`
	Authority        []keyvalue.Condition `json:"authority"`
}

// PrepareGroupDeploy verifies every captured member at one revision and seals
// the ordered activation. The protected native Deploy must join Fence and
// Conditions, so a later revocation or desired-state change blocks admission.
func (service *Service) PrepareGroupDeploy(ctx context.Context, groupRunID string, verify GroupFetchVerifier) (
	GroupDeployAdmission, error,
) {
	var empty GroupDeployAdmission
	if ids.Validate(ids.KindOperation, groupRunID) != nil || verify == nil {
		return empty, errs.New(
			errs.KindValidationFailed,
			"Git group activation requires its identity and Fetch verifier",
		)
	}
	start, err := service.prepareGroupStart(ctx, groupRunID)
	if err != nil {
		return empty, err
	}
	group, at := start.group, start.readRevision
	guards := start.guards
	members := make([]GroupDeployMember, 0, len(group.Members))
	stages := make([]groupFetchStage, 0, len(group.Members))
	for index, member := range group.Members {
		view, err := service.repository.runAt(ctx, member.RunID, at)
		if err != nil {
			return empty, err
		}
		if !matchesGroupRunMember(group, member, view) || view.group == nil ||
			*view.group != group.membership(index) || view.groupRevision <= start.sourceRevision ||
			view.groupRevision >= start.enrollmentRevision {
			return empty, groupChanged()
		}
		entry, authority, err := service.captureGroupDeployMember(ctx, view, verify)
		if err != nil {
			return empty, err
		}
		full, err := exactGroupConditions(slices.Concat(guards, authority), at)
		if err != nil {
			return empty, err
		}
		members = append(members, entry)
		stages = append(stages, groupFetchStage{GroupRunID: group.ID, Member: entry, ReadRevision: at,
			WriterGeneration: start.writerGeneration, Guards: full})
	}
	proofs, err := service.repository.persistGroupFetchStages(ctx, stages, at)
	if err != nil {
		return empty, err
	}
	sealedAuthority := append(slices.Clone(guards), proofs...)
	fence, err := service.repository.sealGroupActivation(
		ctx,
		groupActivation{GroupRunID: group.ID, Members: members, WriterGeneration: start.writerGeneration,
			Authority: guards},
		sealedAuthority,
	)
	if err != nil {
		return empty, err
	}
	return GroupDeployAdmission{
		intent:     GroupDeployIntent{Group: group, Members: members},
		fence:      fence,
		conditions: sealedAuthority,
	}, nil
}

func (service *Service) captureGroupDeployMember(ctx context.Context, view runView,
	verify GroupFetchVerifier,
) (GroupDeployMember, []keyvalue.Condition, error) {
	var empty GroupDeployMember
	run := view.run
	if run.Phase != DeployPending || view.lock <= 0 || view.lockID != run.ID || run.DeployTaskID != "" ||
		ids.Validate(ids.KindTask, run.FetchTaskID) != nil || !validDigest(run.ImageDigest) {
		return empty, nil, errs.New(errs.KindStateConflict, "Git group waits for every member's verified Fetch")
	}
	authority, err := service.nativeAuthority(ctx, view)
	if err != nil {
		return empty, nil, err
	}
	input := TaskInput{Kind: TaskFetch, Target: run.Binding.Target, Placement: run.Placement, TaskID: run.FetchTaskID,
		RequestID: run.ID, ImageRepository: run.ImageRepository(), Digest: run.ImageDigest}
	configDigest, receipt, err := verify(ctx, input, view.readRevision)
	if err != nil {
		return empty, nil, err
	}
	if !validDigest(configDigest) || !hasGroupFetchGuard(receipt, run.FetchTaskID) {
		return empty, nil, errs.New(
			errs.KindStateConflict,
			"Git group Fetch has no exact image configuration or Task proof",
		)
	}
	return GroupDeployMember{GroupRunMember: view.group.Member, FetchTaskID: run.FetchTaskID,
			Image: run.ImageRepository() + "@" + run.ImageDigest, ConfigDigest: configDigest,
			ServingReleaseID: run.Placement.ServingReleaseID},
		append(appendGroupMemberConditions(authority, view), receipt...), nil
}

func hasGroupFetchGuard(guards []keyvalue.Condition, taskID string) bool {
	return slices.ContainsFunc(guards, func(guard keyvalue.Condition) bool {
		return guard.Key == workqueue.TaskKey(taskID) && guard.ModRevision > 0 && !guard.Prefix
	})
}

func exactGroupConditions(guards []keyvalue.Condition, at int64) ([]keyvalue.Condition, error) {
	seen := make(map[string]int64, len(guards))
	unique := make([]keyvalue.Condition, 0, len(guards))
	for _, guard := range guards {
		if guard.Key == "" || guard.Prefix || guard.ModRevision < 0 || guard.ModRevision > at {
			return nil, groupChanged()
		}
		if revision, exists := seen[guard.Key]; exists {
			if revision != guard.ModRevision {
				return nil, groupChanged()
			}
			continue
		}
		seen[guard.Key] = guard.ModRevision
		unique = append(unique, guard)
	}
	return unique, nil
}

func (repository *Repository) sealGroupActivation(ctx context.Context, activation groupActivation,
	guards []keyvalue.Condition,
) (keyvalue.Condition, error) {
	if len(guards)+2 > keyvalue.MaximumOperations {
		return keyvalue.Condition{}, errs.New(
			errs.KindStateConflict,
			"Git group authority exceeds the atomic admission budget",
		)
	}
	key := groupActivationKey(activation.GroupRunID)
	prior, recorded, at, err := repository.readGroupActivation(ctx, activation.GroupRunID, 0)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if recorded > 0 {
		if !slices.Equal(prior.Members, activation.Members) {
			return keyvalue.Condition{}, groupChanged()
		}
		if prior.WriterGeneration == activation.WriterGeneration &&
			slices.Equal(prior.Authority, activation.Authority) {
			fence := condition(key, recorded)
			if err := repository.commitGroupChange(ctx, append(slices.Clone(guards), fence), nil); err != nil {
				return keyvalue.Condition{}, err
			}
			return fence, nil
		}
	}
	encoded, err := recordcodec.Encode(groupActivationKind, activation)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer clear(encoded)
	result, err := repository.store.Transact(ctx, append(slices.Clone(guards), condition(key, recorded)),
		[]keyvalue.Mutation{put(key, encoded)})
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if !result.Succeeded || result.Revision <= at {
		return keyvalue.Condition{}, groupChanged()
	}
	return condition(key, result.Revision), nil
}

func (repository *Repository) readGroupActivation(ctx context.Context, id string, revision int64) (
	groupActivation, int64, int64, error,
) {
	var empty groupActivation
	key := groupActivationKey(id)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return empty, 0, 0, err
	}
	if read == nil || read.ReadRevision <= 0 || revision > 0 && read.ReadRevision != revision || len(read.Values) != 1 {
		return empty, 0, 0, groupChanged()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return empty, 0, read.ReadRevision, nil
	}
	record, err := recordcodec.Decode[groupActivation](value.Value, groupActivationKind)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision ||
		record.GroupRunID != id || len(record.Members) == 0 {
		return empty, 0, 0, groupChanged()
	}
	return record, value.ModRevision, read.ReadRevision, nil
}

// ReadGroupDeployIntent opens only the immutable protected native request, for
// receipt replay even after the Controller generation or live authority changes.
func (service *Service) ReadGroupDeployIntent(ctx context.Context, id string) (GroupDeployIntent, error) {
	if ids.Validate(ids.KindOperation, id) != nil {
		return GroupDeployIntent{}, groupChanged()
	}
	group, source, at, err := service.repository.readGroupRun(ctx, id)
	if err != nil {
		return GroupDeployIntent{}, err
	}
	if group == nil {
		return GroupDeployIntent{}, errs.New(errs.KindRequestNotFound, "Git group Run does not exist")
	}
	activation, revision, _, err := service.repository.readGroupActivation(ctx, id, at)
	if err != nil {
		return GroupDeployIntent{}, err
	}
	if revision == 0 {
		return GroupDeployIntent{}, errs.New(errs.KindRequestNotFound, "Git group activation has not been sealed")
	}
	if revision <= source || len(activation.Members) != len(group.Members) || activation.WriterGeneration == 0 {
		return GroupDeployIntent{}, groupChanged()
	}
	for index, member := range group.Members {
		if activation.Members[index].GroupRunMember != member {
			return GroupDeployIntent{}, groupChanged()
		}
	}
	return GroupDeployIntent{Group: *group, Members: activation.Members}, nil
}
