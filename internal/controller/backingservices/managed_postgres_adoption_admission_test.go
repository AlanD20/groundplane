package backingservices

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyManagedPostgresAdoptionWork(
	t *testing.T,
	source ManagedPostgresAdoptionSource,
	approved ManagedPostgresAdoptionPreparation,
	artifacts ManagedPostgresAdoptionArtifacts,
) {
	t.Helper()
	at := source.Preflight.ObservedAt
	scope := workexecution.Scope{ProjectID: source.Owner.ProjectID, EnvironmentID: source.Owner.EnvironmentID}
	protectedRequest := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("3", 64)}
	accepted := workqueue.TaskSnapshot{Revision: 10, Task: workexecution.Task{
		ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor, Action: workexecution.ActionUpdate,
		Scope: scope, TargetID: scope.ProjectID, TargetName: "database", AcceptedIntent: &protectedRequest,
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Hour),
	}}
	input := ManagedPostgresAdoptionAdmissionInput{Accepted: accepted, Source: source, PreparedAt: at.Add(time.Second)}
	task, item, consumers, err := stagedManagedPostgresAdoptionWork(input, artifacts.Reference)
	if err != nil {
		t.Fatal(err)
	}
	consumer := source.Consumers[0]
	if len(consumers) != 1 || consumers[0].EnvironmentID != consumer.EnvironmentID ||
		!slices.Contains(item.Claims, workexecution.Claim{ScopeID: consumer.EnvironmentID}) {
		t.Fatal("staged Work omitted a reviewed consumer Environment")
	}
	setup := func(work workexecution.Item, witness backingrecords.ManagedPostgresAdoptionArtifactWitness) (workqueue.Change, error) {
		return backingrecords.PrepareManagedPostgresAdoptionWorkArtifacts(
			task,
			work,
			approved.Encoded,
			approved.Reference,
			witness,
			consumers,
			environmentpath.DefaultVolumeRoot,
		)
	}
	witness, err := setup(item, artifacts.Witness)
	if err != nil {
		t.Fatal(err)
	}
	proxySubstitution := artifacts.Witness
	proxySubstitution.Proxy.SHA256 = strings.Repeat("f", 64)
	if _, err := setup(item, proxySubstitution); err == nil {
		t.Fatal("staged Work reused a different proxy artifact digest")
	}
	changed := item
	changed.Placement.HostID = ids.New(ids.KindHost)
	if _, err := setup(changed, artifacts.Witness); err == nil {
		t.Fatal("staged Work moved away from the reviewed incumbent Host")
	}
	changed = item
	changed.Claims = changed.Claims[:2]
	if _, err := setup(changed, artifacts.Witness); err == nil {
		t.Fatal("staged Work allowed a missing consumer exclusion")
	}
	store := &adoptionWorkTestStore{revision: 11, rows: map[string]*keyvalue.KeyValue{}}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	graph := []workexecution.Item{item}
	staged, err := queue.PrepareAcceptedTaskPromotion(t.Context(), accepted, task, graph, graph, true, input.PreparedAt)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := workqueue.PrepareAcceptedBackingTaskReservation(accepted, task, consumers)
	if err != nil {
		t.Fatal(err)
	}
	change, err := workqueue.JoinChanges(staged, claims, witness)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range change.Mutations {
		if mutation.Type == keyvalue.MutationPut {
			store.rows[mutation.Key] = &keyvalue.KeyValue{
				Key:         mutation.Key,
				ModRevision: store.revision,
				Version:     1,
				Value:       mutation.Value,
			}
		}
	}
	view, err := queue.ReadWork(t.Context(), task.ID, item.ID, store.revision)
	if err != nil || view.Task.Task.PublicationComplete || view.Task.Task.Intent != *view.Item.Item.Input {
		t.Fatalf("durable native Work lost its artifact witness or opened its barrier: %v", err)
	}
	if _, err := queue.RequireBackingTaskReservations(t.Context(), view.Task.Task, store.revision); err != nil {
		t.Fatal(err)
	}
	candidate, err := queue.ReadCandidate(
		t.Context(),
		workqueue.QueueEntry{TaskID: task.ID, WorkItemID: item.ID, Revision: store.revision},
		source.Preflight.Actor,
		input.PreparedAt,
		nil,
	)
	if err != nil || candidate.Wait == nil || candidate.Wait.Reason != workexecution.WaitInput {
		t.Fatalf("staged Work could be assigned before the adoption dispatcher exists: %v", err)
	}
	verifyManagedPostgresAdoptionWorkReplay(t, store, queue, task, item, approved, artifacts.Witness)
}

func verifyManagedPostgresAdoptionWorkReplay(
	t *testing.T,
	store *adoptionWorkTestStore,
	queue *workqueue.Repository,
	task workexecution.Task,
	item workexecution.Item,
	approved ManagedPostgresAdoptionPreparation,
	witness backingrecords.ManagedPostgresAdoptionArtifactWitness,
) {
	t.Helper()
	const root = environmentpath.DefaultVolumeRoot
	// Represent the co-published reservation and exact Zone index from the
	// preceding native reservation fixture, using this test's reviewed plan.
	pool := networkreservations.ZonePoolRegistry{Reservations: map[string]string{
		approved.Plan.Preflight.ConsumerNetworkID: approved.Plan.Preflight.ConsumerSubnet.String(),
		approved.Plan.UpstreamNetworkID:           approved.Plan.UpstreamSubnet.String(),
	}}
	zone, err := recordcodec.Encode("zone_pool_registry", pool)
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := recordcodec.Encode("backing-managed-postgres-adoption-plan", struct {
		ProjectID  string               `json:"project_id"`
		Approved   workexecution.Input  `json:"approved"`
		Plan       []byte               `json:"plan"`
		Conditions []keyvalue.Condition `json:"conditions"`
	}{task.Scope.ProjectID, approved.Reference, approved.Encoded, approved.Conditions})
	if err != nil {
		t.Fatal(err)
	}
	zoneKey := networkreservations.ZonePoolRegistryKey(task.Scope.EnvironmentID)
	reservationKey := backingrecords.ManagedPostgresAdoptionReservationKey(task.Scope.ProjectID)
	for id, value := range map[string][]byte{zoneKey: zone, reservationKey: reservation} {
		store.rows[id] = &keyvalue.KeyValue{Key: id, ModRevision: store.revision, Version: 1, Value: value}
	}
	repository, err := backingrecords.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	publishedAt := store.revision
	store.revision++
	read := func() error {
		plan, seen, err := repository.ReadManagedPostgresAdoptionWorkArtifacts(
			t.Context(),
			queue,
			task.ID,
			item.ID,
			publishedAt,
			root,
		)
		if err == nil &&
			(seen != witness || plan.Preflight != approved.Plan.Preflight || plan.UpstreamNetworkID != approved.Plan.UpstreamNetworkID) {
			t.Fatal("replayed Work returned different reviewed material")
		}
		return err
	}
	if err := read(); err != nil {
		t.Fatalf("exact co-published Work could not reopen from the later store view: %v", err)
	}
	for _, key := range []string{zoneKey, reservationKey, backingrecords.ManagedPostgresAdoptionWorkKey(item.ID),
		workqueue.TaskReservationKey(item.Claims[2])} {
		store.rows[key].ModRevision--
		if err := read(); err == nil {
			t.Fatalf("reopened adoption Work with separately written evidence at %s", key)
		}
		store.rows[key].ModRevision++
	}
}

type adoptionWorkTestStore struct {
	workqueue.Store
	revision int64
	rows     map[string]*keyvalue.KeyValue
}

func (store *adoptionWorkTestStore) Get(ctx context.Context, key string) (*keyvalue.GetResult, error) {
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	return &keyvalue.GetResult{ReadRevision: read.ReadRevision, Entry: read.Values[0]}, err
}

func (store *adoptionWorkTestStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	result := &keyvalue.GetManyResult{
		ReadRevision: store.revision,
		Values:       make([]*keyvalue.KeyValue, len(request.Keys)),
	}
	for index, key := range request.Keys {
		if row := store.rows[key]; row != nil {
			copied := *row
			copied.Value = slices.Clone(row.Value)
			result.Values[index] = &copied
		}
	}
	return result, nil
}
