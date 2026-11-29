package environmentprovision

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentexecution"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// RemoteSource pins the hierarchy, desired head and mutation epoch used to
// authorize preparation for a particular Deploy.
type RemoteSource struct {
	ReadRevision        int64 `json:"read_revision"`
	TenantRevision      int64 `json:"tenant_revision"`
	ProjectRevision     int64 `json:"project_revision"`
	EnvironmentRevision int64 `json:"environment_revision"`
	DesiredRevision     int64 `json:"desired_revision"`
	EpochRevision       int64 `json:"epoch_revision"`
}

// RemoteInput uses the existing directory helper contract. Controller storage
// separately binds the work to the selected Deploy and Agent process.
type RemoteInput struct {
	TaskID            string                      `json:"task_id"`
	WorkItemID        string                      `json:"work_item_id"`
	PlanID            string                      `json:"plan_id"`
	Scope             workexecution.Scope         `json:"scope"`
	ServiceID         string                      `json:"service_id"`
	Executor          workexecution.Identity      `json:"executor"`
	ProcessGeneration [16]byte                    `json:"process_generation"`
	VolumeRoot        string                      `json:"volume_root"`
	Environment       hierarchy.EnvironmentRecord `json:"environment"`
	CreatedAt         time.Time                   `json:"created_at"`
	Source            RemoteSource                `json:"source"`
}

func (input RemoteInput) Validate() error {
	if input.Scope.Validate() != nil || ids.Validate(ids.KindService, input.ServiceID) != nil ||
		ids.Validate(ids.KindPlan, input.PlanID) != nil || input.Executor.Validate() != nil ||
		input.Executor.Executor != workexecution.Agent || input.ProcessGeneration == [16]byte{} ||
		!recordcodec.IsCanonicalUTC(
			input.CreatedAt,
		) || hierarchy.ValidateEnvironment(input.Environment) != nil ||
		input.Environment.ID != input.Scope.EnvironmentID || input.Environment.ProjectID != input.Scope.ProjectID ||
		input.Environment.ProvisioningState != hierarchy.EnvironmentProvisioningReady || input.Environment.DeletionTaskID != "" {
		return invalidRemoteInput()
	}
	for _, revision := range []int64{input.Source.TenantRevision, input.Source.ProjectRevision,
		input.Source.EnvironmentRevision, input.Source.DesiredRevision, input.Source.EpochRevision} {
		if revision <= 0 || revision > input.Source.ReadRevision {
			return invalidRemoteInput()
		}
	}
	return environmentexecution.ValidateInput(input.Procedure())
}

func (input RemoteInput) Procedure() *agentpb.EnvironmentProvisionInput {
	return Input{
		TaskID:      input.TaskID,
		WorkItemID:  input.WorkItemID,
		Scope:       input.Scope,
		HostID:      input.Executor.HostID,
		VolumeRoot:  input.VolumeRoot,
		Environment: input.Environment,
		CreatedAt:   input.CreatedAt,
	}.Procedure()
}

func (input RemoteInput) Reference() (workexecution.Input, error) {
	if err := input.Validate(); err != nil {
		return workexecution.Input{}, err
	}
	return environmentexecution.Reference(input.PlanID, input.Procedure())
}

// IsRemoteReleaseAction identifies the native application Tasks that can
// provision an isolated destination directory.
func IsRemoteReleaseAction(action workexecution.Action) bool {
	return action == workexecution.ActionDeploy || action == workexecution.ActionMove
}

func (input RemoteInput) WorkItem(task workexecution.Task) (workexecution.Item, error) {
	ref, err := input.Reference()
	if err != nil {
		return workexecution.Item{}, err
	}
	if !IsRemoteReleaseAction(task.Action) || task.ID != input.TaskID ||
		task.Scope != input.Scope ||
		task.TargetID != input.ServiceID ||
		!task.CreatedAt.Equal(input.CreatedAt) {
		return workexecution.Item{}, invalidRemoteInput()
	}
	item := workexecution.Item{
		ID:        input.WorkItemID,
		TaskID:    input.TaskID,
		Operation: workexecution.Environment,
		TargetID:  input.Scope.EnvironmentID,
		Placement: workexecution.Placement{
			Executor: workexecution.Agent,
			HostID:   input.Executor.HostID,
		},
		Input: &ref,
		Claims: []workexecution.Claim{{ScopeID: input.Scope.EnvironmentID},
			{
				HostID:  input.Executor.HostID,
				ScopeID: input.Scope.EnvironmentID,
			}},
		Phase:     workexecution.Ready,
		Cleanup:   workexecution.CleanupNone,
		CreatedAt: input.CreatedAt,
		UpdatedAt: input.CreatedAt,
		Deadline:  task.Deadline,
	}
	return item, item.Validate()
}

func (input RemoteInput) Match(task workexecution.Task, item workexecution.Item) error {
	expected, err := input.WorkItem(task)
	if err != nil {
		return err
	}
	if item.ID != expected.ID || item.TaskID != expected.TaskID || item.Operation != expected.Operation ||
		item.TargetID != expected.TargetID || item.Placement != expected.Placement || item.Input == nil ||
		*item.Input != *expected.Input || len(item.Dependencies) != 0 ||
		!slices.Equal(item.Claims, expected.Claims) ||
		!item.CreatedAt.Equal(expected.CreatedAt) ||
		item.Deadline.After(expected.Deadline) {
		return remoteDirectoryConflict("remote directory work differs from its captured Release")
	}
	return nil
}

func (repository *Repository) PrepareRemoteCapture(ctx context.Context, task workqueue.TaskSnapshot,
	item workexecution.Item, input RemoteInput, revision int64,
) (workqueue.Change, bool, error) {
	if err := input.Match(task.Task, item); err != nil {
		return workqueue.Change{}, false, err
	}
	if task.Revision <= 0 || task.Revision > revision || task.Task.PublicationComplete || task.Task.FinishedAt != nil ||
		item.Phase != workexecution.Ready ||
		item.AttemptNumber != 0 ||
		item.ForwardRevoked ||
		!item.Deadline.Equal(task.Task.Deadline) {
		return workqueue.Change{}, false, invalidRemoteInput()
	}
	var guards []keyvalue.Condition
	if task.Task.Stop == nil {
		var err error
		guards, err = repository.remoteConditions(ctx, input, revision)
		if err != nil {
			return workqueue.Change{}, false, err
		}
	} else {
		// Stopped Releases retain their immutable membership for native no-effect
		// settlement. The Task guard keeps staging tied to the closed start gate.
		guards = []keyvalue.Condition{{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision}}
	}
	raw, err := recordcodec.Encode("remote_environment_provision_input", input)
	if err != nil {
		return workqueue.Change{}, false, err
	}
	if len(raw) > 8192 {
		clear(raw)
		return workqueue.Change{}, false, invalidRemoteInput()
	}
	key := InputKey(input.WorkItemID)
	read, err := repository.readRemoteSnapshot(ctx, []string{key}, revision)
	if err != nil {
		clear(raw)
		return workqueue.Change{}, false, err
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	guards = append(guards, keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(value)})
	if value != nil {
		defer clear(raw)
		if !bytes.Equal(raw, value.Value) {
			return workqueue.Change{}, false, remoteDirectoryConflict(
				"remote directory capture changed during Deploy publication",
			)
		}
		return workqueue.Change{Conditions: guards}, true, nil
	}
	return workqueue.Change{Conditions: guards,
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: key, Value: raw},
		}}, false, nil
}

func (repository *Repository) LoadRemote(
	ctx context.Context,
	view workqueue.View,
) (RemoteInput, keyvalue.Condition, error) {
	key := InputKey(view.Item.Item.ID)
	read, err := repository.readRemoteSnapshot(ctx, []string{key}, view.ReadRevision)
	if err != nil {
		return RemoteInput{}, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil || len(value.Value) > 8192 {
		return RemoteInput{}, keyvalue.Condition{}, remoteDirectoryConflict(
			"remote directory capture is unavailable",
		)
	}
	input, err := recordcodec.Decode[RemoteInput](value.Value, "remote_environment_provision_input")
	if err != nil {
		return RemoteInput{}, keyvalue.Condition{}, err
	}
	if err := input.Match(view.Task.Task, view.Item.Item); err != nil {
		return RemoteInput{}, keyvalue.Condition{}, err
	}
	return input, keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}

func invalidRemoteInput() error {
	return errs.New(errs.KindValidationFailed, "remote Environment directory capture is invalid")
}

func remoteDirectoryConflict(message string) error {
	return errs.New(errs.KindStateConflict, message)
}
