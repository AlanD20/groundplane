package etcd

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresRuntimeChangeWorkInput struct {
	Accepted                workqueue.TaskSnapshot
	HostID                  string
	Plan                    change.Plan
	Approval                workexecution.Input
	Runtime                 []byte
	Managed                 *change.ManagedEndpointAuthority
	ManagedEndpointApproval workexecution.Input
	ReadRevision            int64
	ReviewGuards            []keyvalue.Condition
	Slot                    changeledger.PostgresReplicationSlotReview
	Bridge                  change.PostgresReplicationBridgeTopology
	BridgePool              netip.Prefix
	ProtectedSetup          changeledger.PostgresReplicationProtectedSetupReview
	DirectEndpoint          func(context.Context, backingservices.PostgresReplicationWriterFenceSource, workexecution.Item) (workqueue.Change, error)
	PreparedAt              time.Time
}

type PreparedPostgresRuntimeChangeWork struct {
	Task      workexecution.Task
	Item      workexecution.Item
	Authority workqueue.Change
}

// PreparePostgresRuntimeChangeWork composes the accepted update, current
// consumer closure and reviewed replication inputs. The accepted-action
// owner must promote the Task and Work member with Authority in one commit.
func (repository *BackupRuntimeRepository) PreparePostgresRuntimeChangeWork(ctx context.Context,
	input PostgresRuntimeChangeWorkInput,
) (PreparedPostgresRuntimeChangeWork, error) {
	var zero PreparedPostgresRuntimeChangeWork
	if repository == nil || repository.store == nil || repository.Planner == nil ||
		keyvalue.ValidateContext(ctx) != nil {
		return zero, errs.New(errs.KindInternal, "PostgreSQL runtime change admission is not configured")
	}
	if err := validatePostgresRuntimeChangeAdmission(input); err != nil {
		return zero, err
	}
	plan, task := input.Plan, input.Accepted.Task
	backings, err := backingservices.NewRepository(repository.store)
	if err != nil {
		return zero, err
	}
	owner, err := backings.ReadBackupOwner(ctx, plan.BackingProject, input.ReadRevision)
	if err != nil {
		return zero, err
	}
	source := input.Slot.Source.Target
	if owner.ReadRevision != input.ReadRevision || owner.EnvironmentID != plan.Environment ||
		owner.ServiceID != plan.Service ||
		owner.Adapter != "postgres" ||
		owner.AdapterVersion != "16" ||
		!owner.OwnsRetainedVolume(source.DataVolumeID, source.DataVolumeKey) {
		return zero, invalidPostgresRuntimeChangeAdmission()
	}
	consumers, err := repository.Planner.PrepareInstanceRestoreConsumers(ctx, plan.BackingProject, input.ReadRevision)
	if err != nil {
		return zero, err
	}
	if consumers.ReadRevision != input.ReadRevision {
		return zero, invalidPostgresRuntimeChangeAdmission()
	}
	host, err := hostbindings.ReadLocal(ctx, repository.store, input.ReadRevision)
	if err != nil {
		return zero, err
	}
	if host.Binding.HostID != input.HostID {
		return zero, invalidPostgresRuntimeChangeAdmission()
	}
	modeGuards, err := postgresRuntimeChangeServingTopology(ctx, backings, owner, host.Binding.HostID, input)
	if err != nil {
		return zero, err
	}
	if err := keyvalue.CheckExactConditions(ctx, repository.store, input.ReviewGuards, input.ReadRevision); err != nil {
		return zero, err
	}
	environments := planRestoreEnvironmentIDs(plan.Environment, consumers.Consumers)
	claims := make([]workexecution.Claim, 0, len(environments)+1)
	for _, environment := range environments {
		claims = append(claims, workexecution.Claim{ScopeID: environment})
	}
	claims = append(claims, workexecution.Claim{ScopeID: plan.Service})
	deadline := input.PreparedAt.Add(6 * time.Hour)
	if task.Deadline.Before(deadline) {
		deadline = task.Deadline
	}
	task.Intent, task.ExpectedItems, task.UpdatedAt = input.Approval, 1, input.PreparedAt
	item := workexecution.Item{
		ID:         ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "backing-postgres-runtime-change"),
		TaskID:     task.ID,
		Operation:  workexecution.BackingChange,
		TargetID:   plan.Service,
		TargetName: task.TargetName,
		Placement:  workexecution.Placement{Executor: workexecution.Agent, HostID: host.Binding.HostID},
		Claims:     claims,
		Input:      &input.Approval,
		Phase:      workexecution.Ready,
		Cleanup:    workexecution.CleanupNone,
		CreatedAt:  input.PreparedAt,
		UpdatedAt:  input.PreparedAt,
		Deadline:   deadline,
	}
	locks, scope, err := repository.prepareBackingChangeFences(ctx, task, input.ReadRevision, consumers.Conditions,
		environments, "backing-postgres-runtime-change", input.PreparedAt)
	if err != nil {
		return zero, err
	}
	defer func() {
		if scope.Mutations != nil {
			keyvalue.ClearMutationValues(scope.Mutations)
		}
	}()
	bindings, err := restoreConsumerScopes(consumers.Consumers)
	if err != nil {
		return zero, err
	}
	ledger, err := changeledger.PreparePublication(owner, task, item, plan, input.Approval, locks)
	if err != nil {
		return zero, err
	}
	reservations, err := workqueue.PrepareAcceptedBackingTaskReservation(input.Accepted, task, bindings)
	if err != nil {
		keyvalue.ClearMutationValues(ledger.Mutations)
		return zero, err
	}
	var reviewConditions []keyvalue.Condition
	reviewConditions = append(reviewConditions, input.ReviewGuards...)
	reviewConditions = append(reviewConditions, modeGuards...)
	reviewConditions = append(reviewConditions, host.Conditions...)
	reviewConditions = append(
		reviewConditions,
		keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: input.Accepted.Revision},
	)
	bridge, err := networkreservations.NewPlanner(repository.store).
		PreparePostgresReplicationBridgeReservation(ctx, input.BridgePool, item.ID, input.Bridge, input.ReadRevision)
	if err != nil {
		keyvalue.ClearMutationValues(ledger.Mutations)
		keyvalue.ClearMutationValues(reservations.Mutations)
		return zero, err
	}
	access, err := changeledger.PreparePostgresReplicationConsumerAccess(item, plan, consumers.Consumers)
	if err != nil {
		keyvalue.ClearMutationValues(ledger.Mutations)
		keyvalue.ClearMutationValues(reservations.Mutations)
		keyvalue.ClearMutationValues(bridge.Mutations)
		return zero, err
	}
	authority, err := preparePostgresRuntimeChangePublication(
		ctx,
		input,
		task,
		item,
		owner,
		scope,
		ledger,
		reservations,
		access,
		bridge,
		workqueue.Change{Conditions: reviewConditions},
	)
	if err != nil {
		return zero, err
	}
	scope.Mutations = nil
	return PreparedPostgresRuntimeChangeWork{Task: task, Item: item, Authority: authority}, nil
}

func validatePostgresRuntimeChangeAdmission(input PostgresRuntimeChangeWorkInput) error {
	plan, task := input.Plan, input.Accepted.Task
	if plan.Operation != change.ChangeRuntime || ids.Validate(ids.KindHost, input.HostID) != nil ||
		input.ReadRevision <= 0 || input.Accepted.Revision <= 0 || !task.PendingPreparation() ||
		task.Actor != workexecution.OperatorActor || task.Action != workexecution.ActionUpdate || task.Stop != nil ||
		task.TargetID != plan.BackingProject || task.Scope != (workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment}) ||
		!backupruntime.ValidBackupRuntimeInstant(
			input.PreparedAt,
		) || input.PreparedAt.Before(task.UpdatedAt) || !input.PreparedAt.Before(task.Deadline) ||
		input.ProtectedSetup.SourceConfigSHA256 != input.Slot.Source.ConfigHash || input.Bridge.Validate() != nil {
		return invalidPostgresRuntimeChangeAdmission()
	}
	if _, err := plan.NewCutover(input.Approval); err != nil {
		return err
	}
	if plan.Mode == change.Direct &&
		(input.DirectEndpoint == nil || input.Managed != nil || input.ManagedEndpointApproval != (workexecution.Input{})) ||
		plan.Mode == change.Managed &&
			(input.DirectEndpoint != nil || input.Managed == nil || input.ManagedEndpointApproval.Validate() != nil) {
		return invalidPostgresRuntimeChangeAdmission()
	}
	return nil
}

func postgresRuntimeChangeServingTopology(
	ctx context.Context,
	backings *backingservices.Repository,
	owner backingservices.BackupOwner,
	hostID string,
	input PostgresRuntimeChangeWorkInput,
) ([]keyvalue.Condition, error) {
	installed, managed, err := backings.FindManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return nil, err
	}
	if !managed && input.Plan.Mode == change.Direct && input.Bridge.Network != owner.BackingNetworkID {
		return []keyvalue.Condition{{Key: backingservices.ManagedPostgresInstallationKey(owner.ProjectID)}}, nil
	}
	if !managed || input.Plan.Mode != change.Managed ||
		!matchesManagedPostgresRuntimeChange(owner, installed, hostID, input) {
		return nil, invalidPostgresRuntimeChangeAdmission()
	}
	return installed.Conditions, nil
}

func matchesManagedPostgresRuntimeChange(
	owner backingservices.BackupOwner,
	installed backingservices.ManagedPostgresInstallationSnapshot,
	hostID string,
	input PostgresRuntimeChangeWorkInput,
) bool {
	topology, authority, bridge := installed.Installation.Topology, input.Managed, input.Bridge
	return authority != nil && installed.ReadRevision == input.ReadRevision && topology.HostID == hostID &&
		authority.HostID == hostID &&
		topology.Primary == input.Slot.Source.Target &&
		topology.PrimaryStorage == input.Slot.Source.Storage &&
		authority.OriginalVolumeKey == topology.Primary.DataVolumeKey &&
		authority.Proxy == topology.Proxy &&
		topology.ConsumerNetwork.ID == owner.BackingNetworkID &&
		authority.ConsumerNetwork == topology.ConsumerNetwork &&
		authority.ConsumerEndpointID == topology.ConsumerEndpointID &&
		authority.ConsumerIP == topology.ConsumerIP &&
		authority.UpstreamNetwork == topology.UpstreamNetwork &&
		authority.Transition.Before == topology.Route &&
		authority.Transition.Port == topology.Port &&
		authority.Transition.After.Upstream == topology.SpareIP &&
		authority.CandidateRenderGeneration > topology.RenderGeneration &&
		authority.CandidateRenderGeneration-topology.RenderGeneration == 1 &&
		bridge.Network != topology.ConsumerNetwork.ID &&
		bridge.Network != topology.UpstreamNetwork.ID &&
		!bridge.Subnet.Overlaps(topology.UpstreamSubnet)
}

func preparePostgresRuntimeChangePublication(
	ctx context.Context,
	input PostgresRuntimeChangeWorkInput,
	task workexecution.Task,
	item workexecution.Item,
	owner backingservices.BackupOwner,
	fragments ...workqueue.Change,
) (workqueue.Change, error) {
	keep := false
	defer func() {
		if !keep {
			for _, fragment := range fragments {
				keyvalue.ClearMutationValues(fragment.Mutations)
			}
		}
	}()
	runtime, err := changeledger.PreparePostgresReplicationRuntimeInput(
		item,
		input.Plan,
		input.Runtime,
		input.Managed,
		input.ManagedEndpointApproval,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	fragments = append(fragments, runtime)
	if !matchesPostgresRuntimeChangeCandidate(owner, input) {
		return workqueue.Change{}, invalidPostgresRuntimeChangeAdmission()
	}
	slot, err := changeledger.PreparePostgresReplicationSlotReview(task, item, input.Plan, input.Slot)
	if err != nil {
		return workqueue.Change{}, err
	}
	fragments = append(fragments, slot)
	bridge, err := changeledger.PreparePostgresReplicationBridgeReview(task, item, input.Plan, input.Bridge)
	if err != nil {
		return workqueue.Change{}, err
	}
	fragments = append(fragments, bridge)
	setup, err := changeledger.PreparePostgresReplicationProtectedSetupReview(
		task,
		item,
		input.Plan,
		input.ProtectedSetup,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	fragments = append(fragments, setup)
	if input.Plan.Mode == change.Direct {
		source := backingservices.PostgresReplicationWriterFenceSource{
			ProjectID:     owner.ProjectID,
			EnvironmentID: owner.EnvironmentID,
			ServiceID:     owner.ServiceID,
			HostID:        item.Placement.HostID,
			Revision:      input.ReadRevision,
			Original:      input.Slot.Source,
			TaskID:        task.ID,
			WorkID:        item.ID,
			WorkInput:     input.Approval,
		}
		endpoint, err := input.DirectEndpoint(ctx, source, item)
		if err != nil {
			return workqueue.Change{}, err
		}
		fragments = append(fragments, endpoint)
		key := backingservices.DirectPostgresReplicationEndpointKey(item.ID)
		if len(endpoint.Mutations) != 1 || endpoint.Mutations[0].Type != keyvalue.MutationPut ||
			endpoint.Mutations[0].Key != key ||
			len(endpoint.Mutations[0].Value) == 0 ||
			!slices.Contains(endpoint.Conditions, keyvalue.Condition{Key: key}) {
			return workqueue.Change{}, invalidPostgresRuntimeChangeAdmission()
		}
	}
	joined, err := workqueue.JoinChanges(fragments...)
	if err != nil {
		return workqueue.Change{}, err
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(joined.Conditions, joined.Mutations); err != nil {
		return workqueue.Change{}, err
	}
	keep = true
	return joined, nil
}

// Runtime bytes have already passed the canonical Plan and engine checks.
func matchesPostgresRuntimeChangeCandidate(
	owner backingservices.BackupOwner,
	input PostgresRuntimeChangeWorkInput,
) bool {
	var runtime agentpb.BackingInstanceRuntime
	if proto.Unmarshal(input.Runtime, &runtime) != nil ||
		runtime.GetImageReference() != input.ProtectedSetup.CandidateImage ||
		runtime.GetCompose().GetAuthorizedVolumeDir() != owner.Environment.VolumeDir ||
		len(runtime.GetCompose().GetVolumes()) != 1 {
		return false
	}
	volume := runtime.GetCompose().GetVolumes()[0]
	if volume.GetVolumeId() != input.Plan.CandidateVolume {
		return false
	}
	for _, current := range owner.Volumes {
		if current.ID == volume.GetVolumeId() || strings.EqualFold(current.Key, volume.GetComposeName()) {
			return false
		}
	}
	return true
}

func invalidPostgresRuntimeChangeAdmission() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL runtime change differs from the accepted Task, reviewed runtime, or serving topology",
	)
}
