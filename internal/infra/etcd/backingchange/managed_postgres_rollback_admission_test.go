package backingchange

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackPromotionGuardsDistinctConsumers(t *testing.T) {
	ctx := t.Context()
	at := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	store := managedRollbackAdmissionStore{
		&rollbackZeroEffectStore{&mvccStore{records: map[string][]keyvalue.KeyValue{}}},
	}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	archive := testInput("8")
	forward := change.Plan{ID: ids.New(ids.KindPlan), Mode: change.Managed, Operation: change.RestoreInstance,
		BackingProject: ids.New(
			ids.KindProject,
		), Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		), PriorVolume: ids.New(ids.KindVolume), CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput: testInput("9"), RestoreArtifact: &archive, Consumers: testInput("7")}
	owner, consumer := seedLockHierarchy(t, store.mvccStore, forward, at)
	another := consumer
	another.EnvironmentID = ids.New(ids.KindEnvironment)
	project, err := hierarchy.DecodeProject(store.at(hierarchy.ProjectKey(another.ProjectID), store.revision).Value)
	if err != nil {
		t.Fatal(err)
	}
	extra := testEnvironment(t, project, another.EnvironmentID, "second", "10.40.0.0/24", at)
	raw, err := hierarchy.EncodeEnvironment(extra)
	writeManagedRollbackAdmissionValue(t, store, hierarchy.EnvironmentKey(extra.ID), raw, err)
	raw, err = backupruntime.EncodeEnvironmentMutationEpochRecord(
		backupruntime.EnvironmentMutationEpochRecord{EnvironmentID: extra.ID},
	)
	writeManagedRollbackAdmissionValue(t, store, hierarchy.EnvironmentMutationEpochKey(extra.ID), raw, err)

	agent := ids.New(ids.KindAgent)
	enrollment, err := hostbindings.PrepareLocalEnrollment(ctx, store, agent)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, enrollment)
	host, err := hostbindings.ReadLocal(ctx, store, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	executor := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     host.Binding.HostID,
		AgentID:    agent,
		Generation: 1,
	}
	provisional := workexecution.Attempt{Executor: executor, StartedAt: &at}
	topology, _ := managedPublicationAssignment(t, provisional, forward)
	forward = topology.ForwardPlan
	scopes := []workexecution.Scope{consumer, another}
	seedManagedRollbackConsumerInputs(
		t,
		store,
		forward,
		topology.Original.Primary,
		topology.Current.ConsumerNetwork.ID,
		at,
		scopes,
	)
	planner := backupplanning.NewPlanner(store)
	selected, err := planner.PrepareInstanceRestoreConsumers(ctx, owner.ProjectID, store.revision)
	if err != nil || len(selected.Consumers) != len(scopes) {
		t.Fatalf("read fixture consumers: %+v, %v", selected, err)
	}
	forward.Consumers, err = InstanceConsumerReference(forward.Consumers.ID, selected.Consumers)
	if err != nil {
		t.Fatal(err)
	}
	forwardRef, err := forward.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := forward.NewCutover(forwardRef)
	if err != nil {
		t.Fatal(err)
	}
	for _, prior := range topology.ForwardCutover.Receipts {
		cutover, err = cutover.Begin(forward)
		if err != nil {
			t.Fatal(err)
		}
		prior.Effect = *cutover.Pending
		cutover, err = cutover.Acknowledge(forward, prior)
		if err != nil {
			t.Fatal(err)
		}
	}
	plan, err := change.PlanRollback(forward, cutover, change.RollbackRequest{ID: ids.New(ids.KindPlan),
		Retained: topology.Endpoint.Original, EndpointEpoch: topology.Current.Route.Generation, DiscardCandidateWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	topology.Endpoint.Plan = forwardRef
	authority, approval, err := change.CaptureManagedPostgresRollbackAuthority(plan, forward,
		cutover, topology.Endpoint, topology.Current, topology.Original, topology.OriginalFence.FinishedAt)
	if err != nil {
		t.Fatal(err)
	}
	// Use a sealed Managed review basis. The existing Managed fixtures start
	// after forward execution and cannot reopen a successful restore.
	scope := workexecution.Scope{ProjectID: forward.BackingProject, EnvironmentID: forward.Environment}
	sourceTask := workexecution.Task{
		ID:                  ids.New(ids.KindTask),
		Actor:               workexecution.OperatorActor,
		Action:              workexecution.ActionRestore,
		TargetID:            scope.ProjectID,
		Scope:               scope,
		Intent:              forwardRef,
		ExpectedItems:       1,
		PublicationComplete: true,
		Progress: workexecution.Progress{
			Succeeded: 1,
		},
		CreatedAt: at.Add(-time.Hour),
		UpdatedAt: at.Add(-time.Minute),
		Deadline:  at.Add(time.Hour),
	}
	sourceTask, err = workexecution.CompleteTask(sourceTask, at.Add(-time.Minute), at.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	raw, err = workqueue.EncodeTask(sourceTask)
	sourceRevision := writeManagedRollbackAdmissionValue(t, store, workqueue.TaskKey(sourceTask.ID), raw, err)
	intent := testInput("4")
	pending := workexecution.Task{
		ID:             ids.New(ids.KindTask),
		Actor:          workexecution.OperatorActor,
		Action:         workexecution.ActionRollback,
		TargetID:       scope.ProjectID,
		Scope:          scope,
		AcceptedIntent: &intent,
		CreatedAt:      at,
		UpdatedAt:      at,
		Deadline:       at.Add(time.Hour),
	}
	accepted := publishRollbackZeroEffectAccepted(t, store.rollbackZeroEffectStore, repository.work, pending)
	basis := postgresRollbackBasis{forward: forward, plan: plan,
		attempt: AttemptRef{
			TaskID:    sourceTask.ID,
			WorkID:    ids.New(ids.KindWorkItem),
			AttemptID: ids.New(ids.KindAttempt),
			Executor:  executor,
		},
		task: workqueue.TaskSnapshot{Task: sourceTask, Revision: sourceRevision}, revision: store.revision,
		guards: []keyvalue.Condition{{Key: workqueue.TaskKey(sourceTask.ID), ModRevision: sourceRevision}}}
	prepared, err := repository.preparePostgresRollbackWork(ctx, planner, accepted, basis, approval, &authority, at)
	if err != nil {
		t.Fatal(err)
	}
	promotion, err := repository.work.PrepareAcceptedTaskPromotion(
		ctx,
		accepted,
		prepared.Task,
		[]workexecution.Item{prepared.Item},
		nil,
		false,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	publish := func(store managedRollbackAdmissionStore) (keyvalue.TransactionResult, error) {
		t.Helper()
		publisher, err := workqueue.NewBackingRecoveryPublisher(store)
		if err != nil {
			t.Fatal(err)
		}
		return publisher.Commit(
			ctx,
			workqueue.BackingInstanceRollbackPreparationKind,
			accepted,
			prepared.Task,
			prepared.Item,
			at,
			promotion,
			prepared.Authority,
		)
	}
	for _, consumerScope := range scopes {
		race := managedRollbackAdmissionStore{&rollbackZeroEffectStore{forkRollbackJoinedStore(store.mvccStore)}}
		key := hierarchy.EnvironmentMutationEpochKey(consumerScope.EnvironmentID)
		putRollbackJoined(t, race.mvccStore, key, race.at(key, race.revision).Value)
		result, err := publish(race)
		if err != nil || result.Succeeded ||
			race.at(managedPostgresRollbackStateKey(prepared.Item.ID), race.revision) != nil {
			t.Fatalf(
				"promotion ignored changed consumer epoch for %s: %+v, %v",
				consumerScope.EnvironmentID,
				result,
				err,
			)
		}
	}
	result, err := publish(store)
	if err != nil || !result.Succeeded {
		t.Fatalf("publish Managed rollback: %+v, %v", result, err)
	}
	workID := prepared.Item.ID
	view, err := repository.work.ReadWork(ctx, pending.ID, workID, result.Revision)
	if err != nil || view.Task.Revision != result.Revision || view.Item.Revision != result.Revision ||
		view.Task.Task.Intent != approval || view.Item.Item.Input == nil || *view.Item.Item.Input != approval {
		t.Fatalf("promotion did not publish the exact accepted Task and sealed work together: %+v, %v", view, err)
	}
	stateKey := managedPostgresRollbackStateKey(workID)
	managed, err := decode[storedManagedPostgresRollback](
		managedPostgresRollbackStateKind,
		store.at(stateKey, result.Revision),
		stateKey,
		result.Revision,
	)
	if err != nil || managed.Plan.Mode != change.Managed || managed.Approval != approval ||
		managed.Authority != authority ||
		store.at(postgresRollbackStateKey(workID), result.Revision) != nil {
		t.Fatalf("wrong rollback mode or approval persisted: %+v, %v", managed, err)
	}
	for _, id := range []string{scope.EnvironmentID, consumer.EnvironmentID, another.EnvironmentID} {
		lock := store.at(hierarchy.EnvironmentOperationLockKey(id), result.Revision)
		if lock == nil || lock.ModRevision != result.Revision {
			t.Fatalf("promotion did not acquire %s atomically", id)
		}
	}
}

func seedManagedRollbackConsumerInputs(
	t *testing.T,
	store managedRollbackAdmissionStore,
	plan change.Plan,
	original change.FenceTarget,
	networkID string,
	at time.Time,
	scopes []workexecution.Scope,
) {
	t.Helper()
	putRollbackJoined(
		t,
		store.mvccStore,
		hierarchy.ProjectPlatformOwnerPrefix+plan.BackingProject,
		[]byte(plan.BackingProject),
	)
	putRollbackJoined(
		t,
		store.mvccStore,
		hierarchy.EnvironmentOwnerKey(plan.BackingProject, plan.Environment),
		[]byte(plan.Environment),
	)
	revision := ids.New(ids.KindTask)
	logical := original
	logical.ServiceID, logical.ComposeName = plan.Service, "postgres"
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(
		publicationFixtureRetainedArtifact(t, logical, networkID),
	)
	if err != nil {
		t.Fatal(err)
	}
	projection := environmentprojection.EnvironmentComposeProjection{
		EnvironmentID:     plan.Environment,
		RevisionID:        revision,
		RenderGeneration:  logical.RenderGeneration,
		ComposeArtifact:   artifact,
		NormalizedCompose: []byte("services: {postgres: {image: postgres:16.2-alpine}}"),
		DesiredServices: []services.EnvironmentServiceProjection{
			{EnvironmentID: plan.Environment, BackingNetworkID: networkID,
				Desired: core.Service{
					ID:             plan.Service,
					Name:           "postgres",
					Adapter:        "postgres",
					AdapterVersion: "16",
					Image:          "postgres:16.2-alpine",
					Mounts:         []core.Mount{{Volume: logical.DataVolumeID, Mount: change.Postgres.DataPath()}},
				}},
		},
		Volumes: []environmentprojection.EnvironmentVolumeIdentity{
			{ID: logical.DataVolumeID, Key: logical.DataVolumeKey, Slug: "postgres-data"},
		},
		VolumeMounts: []environmentprojection.EnvironmentServiceVolumeMount{
			{ServiceID: plan.Service, VolumeID: logical.DataVolumeID,
				Target: change.Postgres.DataPath()},
		},
	}
	raw, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(projection)
	writeManagedRollbackAdmissionValue(
		t,
		store,
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(plan.Environment, revision),
		raw,
		err,
	)
	digest := sha256.Sum256(raw)
	raw, err = blueprints.EncodeEnvironmentBlueprintSeal(
		blueprints.EnvironmentBlueprintSeal{EnvironmentID: plan.Environment, RevisionID: revision,
			SourceKind: blueprints.EnvironmentBlueprintSourceMutation, RenderGeneration: projection.RenderGeneration, ProjectionSchema: blueprints.EnvironmentDesiredInputSchema,
			AuditBytes: 1, AuditChunks: 1, AuditSHA256: digest, ProjectionBytes: 1, ProjectionChunks: 1, ProjectionSHA256: digest, DependencyDigest: digest},
	)
	writeManagedRollbackAdmissionValue(
		t,
		store,
		blueprints.EnvironmentBlueprintRootKey(plan.Environment, revision),
		raw,
		err,
	)
	raw, err = idempotency.EncodeTaskReference(revision)
	writeManagedRollbackAdmissionValue(t, store, blueprints.EnvironmentBlueprintHeadKey(plan.Environment), raw, err)
	for _, scope := range scopes {
		id := ids.New(ids.KindAttach)
		connection := attachments.Record{
			ID:                   id,
			CredentialAttachID:   id,
			Name:                 "database",
			ServiceID:            ids.New(ids.KindService),
			EnvironmentID:        scope.EnvironmentID,
			BackingProjectID:     plan.BackingProject,
			BackingEnvironmentID: plan.Environment,
			BackingServiceID:     plan.Service,
			BackingNetworkID:     networkID,
			Status:               core.AttachReady,
			Operation:            attachments.AttachOperationProvision,
			TaskID:               ids.New(ids.KindTask),
			CreatedAt:            at,
		}
		raw, err := attachments.EncodeAttachRecord(connection)
		writeManagedRollbackAdmissionValue(t, store, attachments.AttachKey(id), raw, err)
		for _, key := range []string{attachments.AttachOwnerKey(scope.EnvironmentID, id), attachments.AttachServiceKey(connection.ServiceID, id),
			attachments.AttachBackingProjectKey(plan.BackingProject, id), attachments.AttachBackingServiceKey(plan.Service, id)} {
			putRollbackJoined(t, store.mvccStore, key, []byte(id))
		}
		intent := testInput("5")
		raw, err = attachments.EncodeAppliedBinding(
			attachments.AppliedBinding{TaskID: connection.TaskID, WorkItemID: ids.New(ids.KindWorkItem),
				OperationID: ids.New(
					ids.KindOperation,
				), Input: intent, AuthoredSpecSHA256: intent.SHA256, Consumer: connection, Credential: connection},
		)
		writeManagedRollbackAdmissionValue(t, store, attachments.AppliedBindingKey(id), raw, err)
	}
}

func writeManagedRollbackAdmissionValue(
	t *testing.T,
	store managedRollbackAdmissionStore,
	key string,
	raw []byte,
	err error,
) int64 {
	t.Helper()
	if err != nil {
		t.Fatalf("encode fixture %s: %v", key, err)
	}
	return putRollbackJoined(t, store.mvccStore, key, raw)
}

type managedRollbackAdmissionStore struct{ *rollbackZeroEffectStore }

func (store managedRollbackAdmissionStore) Get(_ context.Context, key string) (*keyvalue.GetResult, error) {
	return &keyvalue.GetResult{Entry: store.at(key, store.revision), ReadRevision: store.revision}, nil
}

func (store managedRollbackAdmissionStore) TransactBackingRecovery(ctx context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	return store.Transact(ctx, conditions, mutations)
}
