package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackInstallationKind = "backing-managed-postgres-rollback-installation"

type ManagedPostgresRollbackInstallationInput struct {
	Assignment      executionplan.ManagedPostgresRollbackAssignment
	Terminal        workexecution.Attempt
	TaskCreatedAt   time.Time
	PriorRevision   int64
	PriorReference  workexecution.Input
	AttemptGuard    keyvalue.Condition
	CheckpointGuard keyvalue.Condition
	ServingGuard    keyvalue.Condition
}

type managedPostgresRollbackInstallation struct {
	Previous      ManagedPostgresPreviousInstallation             `json:"previous"`
	Assignment    executionplan.ManagedPostgresRollbackAssignment `json:"assignment"`
	Terminal      workexecution.Attempt                           `json:"terminal"`
	Checkpoint    workexecution.Checkpoint                        `json:"checkpoint"`
	TaskCreatedAt time.Time                                       `json:"task_created_at"`
	HeadRevision  int64                                           `json:"head_revision"`
}

type ManagedPostgresTerminalRollbackInstallation struct {
	Topology   change.ManagedPostgresTopology
	Previous   ManagedPostgresPreviousInstallation
	Checkpoint workexecution.Checkpoint
	Condition  keyvalue.Condition
}

func ManagedPostgresRollbackInstallationKey(projectID, taskID string) string {
	return ManagedPostgresInstallationKey(projectID) + "/rollback/" + taskID
}

// PrepareManagedPostgresRollbackInstallation stages topology and immutable
// history for the same transaction that finishes native Work and publishes the
// restored desired state. The retained physical runtime keeps its original
// Compose and artifact identity while the logical generation advances.
func (repository *Repository) PrepareManagedPostgresRollbackInstallation(ctx context.Context, owner BackupOwner,
	input ManagedPostgresRollbackInstallationInput,
) (workqueue.Change, error) {
	var zero workqueue.Change
	current, err := repository.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return zero, err
	}
	saved := input.Assignment
	if current.Revision != input.PriorRevision || current.Reference != input.PriorReference ||
		current.Installation.Topology != saved.Current || current.Installation.PromotionTaskID == "" ||
		current.Previous == nil || current.Previous.Topology != saved.Original ||
		saved.ReadRevision != owner.ReadRevision || !managedOwnerHead(owner, current.PromotionRevision) {
		return zero, invalidManagedPostgresInstallation()
	}
	record := managedPostgresRollbackInstallation{
		Previous:      managedInstallationVersion(current),
		Assignment:    saved,
		Terminal:      input.Terminal,
		TaskCreatedAt: input.TaskCreatedAt,
		HeadRevision:  current.PromotionRevision,
	}
	checkpoint, err := repository.readManagedPostgresRollbackInstallationCheckpoint(ctx, owner.ReadRevision, input)
	if err != nil {
		return zero, err
	}
	record.Checkpoint = checkpoint
	topology, err := managedRestoredPostgresTopology(record)
	if err != nil {
		return zero, err
	}
	installed := ManagedPostgresInstallation{
		Topology:       topology,
		InstalledBy:    current.Installation.InstalledBy,
		RollbackTaskID: input.Terminal.TaskID,
	}
	row, err := recordcodec.Encode(managedPostgresInstallKind, installed)
	if err != nil {
		return zero, err
	}
	witness, err := recordcodec.Encode(managedPostgresRollbackInstallationKind, record)
	if err != nil {
		return zero, err
	}
	key := ManagedPostgresInstallationKey(owner.ProjectID)
	history := ManagedPostgresRollbackInstallationKey(owner.ProjectID, input.Terminal.TaskID)
	return workqueue.JoinChanges(workqueue.Change{Conditions: current.Conditions}, workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: history}, input.AttemptGuard, input.CheckpointGuard, input.ServingGuard},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: row},
			{Type: keyvalue.MutationPut, Key: history, Value: witness}},
	})
}

func (repository *Repository) readManagedPostgresRollbackInstallationCheckpoint(ctx context.Context, revision int64,
	input ManagedPostgresRollbackInstallationInput,
) (workexecution.Checkpoint, error) {
	var zero workexecution.Checkpoint
	attempt, saved := input.Terminal, input.Assignment
	guards := []keyvalue.Condition{input.AttemptGuard, input.CheckpointGuard, input.ServingGuard}
	keys := []string{input.AttemptGuard.Key, input.CheckpointGuard.Key, input.ServingGuard.Key}
	if input.AttemptGuard.Key != workqueue.AttemptKey(attempt.ID) ||
		input.CheckpointGuard.Key != workqueue.CheckpointKey(attempt.ID) ||
		input.ServingGuard.Key == "" || input.ServingGuard.Key == keys[0] || input.ServingGuard.Key == keys[1] ||
		input.CheckpointGuard.ModRevision != saved.ServingRevision || input.ServingGuard.ModRevision != saved.ServingRevision {
		return zero, invalidManagedPostgresInstallation()
	}
	for _, guard := range guards {
		if guard.Prefix || guard.ModRevision <= input.PriorRevision || guard.ModRevision > revision {
			return zero, invalidManagedPostgresInstallation()
		}
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Revision: revision, Keys: keys})
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return zero, invalidManagedPostgresInstallation()
	}
	defer keyvalue.ClearValues(read.Values)
	for index, row := range read.Values {
		if row == nil || row.Key != keys[index] || row.ModRevision != guards[index].ModRevision {
			return zero, invalidManagedPostgresInstallation()
		}
	}
	running, err := workqueue.DecodeAttempt(read.Values[0].Value)
	if err != nil || !workexecution.SameAssignment(running, attempt) || running.FinishedAt != nil ||
		running.StartedAt == nil || attempt.StartedAt == nil || !running.StartedAt.Equal(*attempt.StartedAt) ||
		read.Values[2].Version != 1 || managedPromotionSHA(read.Values[2].Value) != saved.ServingProof.SHA256 {
		return zero, invalidManagedPostgresInstallation()
	}
	return workqueue.DecodeCheckpoint(read.Values[1].Value)
}

func managedRestoredPostgresTopology(
	record managedPostgresRollbackInstallation,
) (change.ManagedPostgresTopology, error) {
	var zero change.ManagedPostgresTopology
	saved, terminal, checkpoint := record.Assignment, record.Terminal, record.Checkpoint
	previous := record.Previous
	current, prior, serving := saved.Current, saved.Original, saved.Serving
	reference, err := current.Reference(current.Primary.AppliedPlanID)
	if err != nil || previous.Topology != current || previous.Reference != reference || previous.Version < 2 ||
		record.HeadRevision <= 0 || record.HeadRevision > previous.Revision || previous.Revision >= saved.StateRevision ||
		terminal.Validate() != nil || terminal.Outcome != workexecution.Succeeded || terminal.StartedAt == nil ||
		terminal.FinishedAt == nil || terminal.Result == nil || *terminal.Result != saved.ServingProof ||
		serving == nil || saved.Fenced == nil || saved.Started == nil || saved.Switched == nil ||
		!recordcodec.IsCanonicalUTC(record.TaskCreatedAt) || record.TaskCreatedAt.After(terminal.AssignedAt) ||
		checkpoint.AttemptID != terminal.ID || checkpoint.Sequence != 5 || checkpoint.Evidence != saved.ServingProof ||
		checkpoint.StageID != ids.DeriveAt(
			ids.KindStep,
			record.TaskCreatedAt,
			terminal.TaskID,
			"backing-rollback/"+string(change.VerifyOriginalServing),
		) ||
		!recordcodec.IsCanonicalUTC(
			checkpoint.RecordedAt,
		) || checkpoint.RecordedAt.Before(serving.Readback.ObservedAt) ||
		checkpoint.RecordedAt.After(*terminal.FinishedAt) {
		return zero, invalidManagedPostgresInstallation()
	}
	running := terminal
	running.FinishedAt, running.Result, running.Outcome = nil, nil, ""
	if !executionplan.ValidManagedPostgresRollbackServingRecordTime(running, *serving, checkpoint.RecordedAt) {
		return zero, invalidManagedPostgresInstallation()
	}
	wire, err := executionplan.EncodeManagedPostgresRollbackAssignment(running, saved)
	if err != nil {
		return zero, err
	}
	clear(wire.GetManagedPostgresRollback())
	witness, err := environmentprojection.EncodeBackingManagedPostgresRollbackServingWitness(
		environmentprojection.BackingManagedPostgresRollbackServingWitness{
			Attempt: environmentprojection.BackingPostgresRollbackAttempt{
				TaskID:    terminal.TaskID,
				WorkID:    terminal.WorkItemID,
				AttemptID: terminal.ID,
				Executor:  terminal.Executor,
			},
			Observation: *serving, RecordedAt: checkpoint.RecordedAt,
		},
	)
	if err != nil || managedPromotionSHA(witness) != saved.ServingProof.SHA256 {
		return zero, invalidManagedPostgresInstallation()
	}
	readback := serving.Readback
	next := prior
	// OwnerHeadRevision identifies the head being replaced. The new head must
	// be co-published at the installation row's MVCC revision by the caller.
	next.OwnerHeadRevision, next.RenderGeneration = record.HeadRevision, current.RenderGeneration+1
	next.Primary.StartedAt, next.Primary.RestartPolicy = readback.OriginalStartedAt, readback.Policy
	next.PrimaryEndpointID = readback.OriginalEndpointID
	next.Route, next.ConfigSHA256 = saved.Authority.Reverse.After, readback.ConfigSHA256
	next.SpareIP, next.ObservedAt = current.Route.Upstream, readback.ObservedAt
	if next.Validate() != nil {
		return zero, invalidManagedPostgresInstallation()
	}
	return next, nil
}

type managedPostgresRollbackInstallationReader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

// ReadManagedPostgresTerminalRollbackInstallation checks the immutable witness
// by Task and terminal revision even if the live topology has advanced.
func ReadManagedPostgresTerminalRollbackInstallation(
	ctx context.Context,
	store managedPostgresRollbackInstallationReader,
	projectID string,
	terminal workqueue.AttemptSnapshot,
	revision int64,
) (ManagedPostgresTerminalRollbackInstallation, error) {
	var zero ManagedPostgresTerminalRollbackInstallation
	attempt := terminal.Attempt
	if store == nil || keyvalue.ValidateContext(ctx) != nil || ids.Validate(ids.KindProject, projectID) != nil ||
		attempt.Validate() != nil || attempt.Outcome != workexecution.Succeeded || attempt.StartedAt == nil ||
		attempt.FinishedAt == nil || attempt.Result == nil || terminal.Revision <= 0 || revision < terminal.Revision {
		return zero, invalidManagedPostgresInstallation()
	}
	record, row, err := readManagedPostgresRollbackInstallationRecord(
		ctx,
		store,
		projectID,
		attempt.TaskID,
		terminal.Revision,
		revision,
	)
	if err != nil {
		return zero, err
	}
	if !matchesManagedPostgresPromotionAttempt(record.Terminal, attempt) {
		return zero, invalidManagedPostgresInstallation()
	}
	next, err := managedRestoredPostgresTopology(record)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresTerminalRollbackInstallation{
		Topology:   next,
		Previous:   record.Previous,
		Checkpoint: record.Checkpoint,
		Condition:  row,
	}, nil
}

func readManagedPostgresRollbackInstallationRecord(ctx context.Context, store managedPostgresRollbackInstallationReader,
	projectID, taskID string, publication, revision int64,
) (managedPostgresRollbackInstallation, keyvalue.Condition, error) {
	var zero managedPostgresRollbackInstallation
	var noRow keyvalue.Condition
	if ids.Validate(ids.KindTask, taskID) != nil {
		return zero, noRow, invalidManagedPostgresInstallation()
	}
	key := ManagedPostgresRollbackInstallationKey(projectID, taskID)
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return zero, noRow, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return zero, noRow, invalidManagedPostgresInstallation()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision != publication {
		return zero, noRow, invalidManagedPostgresInstallation()
	}
	record, err := recordcodec.Decode[managedPostgresRollbackInstallation](
		row.Value,
		managedPostgresRollbackInstallationKind,
	)
	if err != nil || record.Terminal.TaskID != taskID || record.Assignment.ForwardPlan.BackingProject != projectID ||
		record.Assignment.ReadRevision >= publication || record.Assignment.ServingRevision >= publication {
		return zero, noRow, invalidManagedPostgresInstallation()
	}
	return record, keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, nil
}

func (repository *Repository) readManagedPostgresRollbackInstallation(
	ctx context.Context,
	owner BackupOwner,
	snapshot ManagedPostgresInstallationSnapshot,
) (ManagedPostgresInstallationSnapshot, error) {
	var zero ManagedPostgresInstallationSnapshot
	source, topology := snapshot.Installation, snapshot.Installation.Topology
	origin := source.InstalledBy
	if snapshot.Version < 3 || source.PromotionTaskID != "" || owner.Adapter != "postgres" ||
		owner.AdapterVersion != "16" ||
		owner.RenderGeneration != topology.RenderGeneration ||
		!managedOwnerHead(owner, snapshot.Revision) ||
		topology.ServiceID != owner.ServiceID ||
		topology.Primary.ProjectID != owner.ProjectID ||
		topology.Primary.EnvironmentID != owner.EnvironmentID ||
		topology.ConsumerNetwork.ID != owner.BackingNetworkID ||
		!owner.OwnsRetainedVolume(topology.Primary.DataVolumeID, topology.Primary.DataVolumeKey) ||
		origin.Validate() != nil ||
		origin.Direction != workexecution.Forward ||
		origin.Executor.Executor != workexecution.Agent ||
		origin.Executor.HostID != topology.HostID ||
		origin.Outcome != workexecution.Succeeded ||
		origin.StartedAt == nil ||
		origin.FinishedAt == nil ||
		origin.Input.ID != topology.Proxy.AppliedPlanID ||
		topology.Proxy.StartedAt.Before(*origin.StartedAt) ||
		topology.Proxy.StartedAt.After(*origin.FinishedAt) {
		return zero, invalidManagedPostgresInstallation()
	}
	record, row, err := readManagedPostgresRollbackInstallationRecord(
		ctx,
		repository.store,
		owner.ProjectID,
		source.RollbackTaskID,
		snapshot.Revision,
		owner.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if record.Previous.Version != snapshot.Version-1 || record.Terminal.StartedAt == nil ||
		record.Terminal.StartedAt.Before(*origin.FinishedAt) {
		return zero, invalidManagedPostgresInstallation()
	}
	next, err := managedRestoredPostgresTopology(record)
	if err != nil || next != topology {
		return zero, invalidManagedPostgresInstallation()
	}
	ref, err := next.Reference(next.Primary.AppliedPlanID)
	if err != nil {
		return zero, err
	}
	snapshot.Reference, snapshot.Previous = ref, &record.Previous
	snapshot.Conditions = append(snapshot.Conditions, row)
	return snapshot, nil
}
