package etcd

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	testhierarchy "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	testhierarchydeletion "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	testkeyvalue "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Rationale (OWN-07): an aggregate deletion must not adopt a descendant deletion's
// cleanup authority. The descendant tombstone survives failure for explicit
// retry, so both Project and Tenant publication must leave the aggregate
// untouched while that authority exists.
func TestHierarchyDeletionRejectsDescendantDeletionAuthority(t *testing.T) {
	for _, target := range []struct {
		name       string
		kind       testhierarchydeletion.HierarchyDeletionTargetKind
		op         testhierarchydeletion.HierarchyDeletionOperationKind
		project    bool
		concurrent bool
		available  bool
		reserve    bool
	}{
		{name: "project", kind: testhierarchydeletion.HierarchyDeletionTargetProject, op: testhierarchydeletion.HierarchyDeletionOperationProject},
		{name: "tenant", kind: testhierarchydeletion.HierarchyDeletionTargetTenant, op: testhierarchydeletion.HierarchyDeletionOperationTenant},
		{name: "tenant_with_deleting_project", kind: testhierarchydeletion.HierarchyDeletionTargetTenant,
			op: testhierarchydeletion.HierarchyDeletionOperationTenant, project: true},
		{name: "project_race", kind: testhierarchydeletion.HierarchyDeletionTargetProject,
			op: testhierarchydeletion.HierarchyDeletionOperationProject, concurrent: true},
		{name: "tenant_race", kind: testhierarchydeletion.HierarchyDeletionTargetTenant,
			op: testhierarchydeletion.HierarchyDeletionOperationTenant, concurrent: true},
		{name: "available_project", kind: testhierarchydeletion.HierarchyDeletionTargetProject,
			op: testhierarchydeletion.HierarchyDeletionOperationProject, available: true},
		{name: "available_tenant", kind: testhierarchydeletion.HierarchyDeletionTargetTenant,
			op: testhierarchydeletion.HierarchyDeletionOperationTenant, available: true},
		{name: "reservation_blocks_project", kind: testhierarchydeletion.HierarchyDeletionTargetProject,
			op: testhierarchydeletion.HierarchyDeletionOperationProject, reserve: true, concurrent: true},
		{name: "reservation_blocks_tenant", kind: testhierarchydeletion.HierarchyDeletionTargetTenant,
			op: testhierarchydeletion.HierarchyDeletionOperationTenant, reserve: true, concurrent: true},
		{name: "project_deletion_blocks_reservation", kind: testhierarchydeletion.HierarchyDeletionTargetProject,
			op: testhierarchydeletion.HierarchyDeletionOperationProject, reserve: true, available: true},
		{name: "tenant_deletion_blocks_reservation", kind: testhierarchydeletion.HierarchyDeletionTargetTenant,
			op: testhierarchydeletion.HierarchyDeletionOperationTenant, reserve: true, available: true},
	} {
		t.Run(target.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			store := newMemoryHierarchyStore()
			hierarchy, err := newHierarchyRepository(store)
			if err != nil {
				t.Fatalf("newHierarchyRepository() error = %v", err)
			}
			now := time.Date(2026, 9, 20, 19, 0, 0, 0, time.UTC)
			tenant := testhierarchy.TenantRecord{ID: ids.NewAt(ids.KindTenant, now, 1), Slug: "tenant", Name: "Tenant"}
			if _, err = hierarchy.CreateTenant(ctx, tenant); err != nil {
				t.Fatalf("CreateTenant() error = %v", err)
			}
			project := testhierarchy.ProjectRecord{
				ID: ids.NewAt(ids.KindProject, now, 2), TenantID: tenant.ID,
				Slug: "project", Name: "Project", Kind: testhierarchy.ProjectKindTenant,
			}
			if _, err = hierarchy.CreateProject(ctx, project); err != nil {
				t.Fatalf("CreateProject() error = %v", err)
			}
			environment := testhierarchy.EnvironmentRecord{
				ID: ids.NewAt(ids.KindEnvironment, now, 3), ProjectID: project.ID,
				Name: "production", NetworkPool: "10.120.254.0/24",
				VolumeDir: "/var/lib/groundplane/vol/" + tenant.ID + "/" + project.ID + "/" +
					ids.NewAt(ids.KindEnvironment, now, 3),
				ProvisioningState: testhierarchy.EnvironmentProvisioningReady,
				CreateTaskID:      ids.NewAt(ids.KindTask, now, 4), CreatedAt: now,
			}
			if _, err = hierarchy.CreateEnvironment(ctx, environment); err != nil {
				t.Fatalf("CreateEnvironment() error = %v", err)
			}
			journal, err := newHierarchyDeletionRepository(store)
			if err != nil {
				t.Fatalf("newHierarchyDeletionRepository() error = %v", err)
			}
			child := hierarchyDeletionCreationTestBegin(
				now,
				testhierarchydeletion.HierarchyDeletionTargetEnvironment,
				environment.ID,
				testhierarchydeletion.HierarchyDeletionOperationEnvironment,
				"d",
			)
			if target.project {
				child = hierarchyDeletionCreationTestBegin(
					now,
					testhierarchydeletion.HierarchyDeletionTargetProject,
					project.ID,
					testhierarchydeletion.HierarchyDeletionOperationProject,
					"d",
				)
			}
			startChild := func() error {
				_, childErr := captureHierarchyDeletionFixture(ctx, journal, child)
				return childErr
			}
			var reservation workqueue.Change
			if target.reserve {
				scope := workexecution.Scope{TenantID: tenant.ID, ProjectID: project.ID, EnvironmentID: environment.ID}
				reservation = stageHierarchyReservationFixture(t, store, scope, now)
				defer testkeyvalue.ClearMutationValues(reservation.Mutations)
				startChild = func() error {
					result, err := store.Transact(ctx, reservation.Conditions, reservation.Mutations)
					if err == nil && !result.Succeeded {
						return errs.New(errs.KindStateConflict, "could not reserve fixture Environment")
					}
					return err
				}
			}
			raceStore := &descendantDeletionRaceStore{memoryHierarchyStore: store}
			if target.concurrent {
				raceStore.before = startChild
			} else if !target.available {
				if err = startChild(); err != nil {
					t.Fatalf("Begin(child deletion) error = %v", err)
				}
			}
			parentJournal, err := newHierarchyDeletionRepository(raceStore)
			if err != nil {
				t.Fatalf("newHierarchyDeletionRepository(parent) error = %v", err)
			}

			targetID := project.ID
			if target.kind == testhierarchydeletion.HierarchyDeletionTargetTenant {
				targetID = tenant.ID
			}
			begin := hierarchyDeletionCreationTestBegin(now.Add(time.Second), target.kind, targetID, target.op, "a")
			_, err = captureHierarchyDeletionFixture(ctx, parentJournal, begin)
			if target.available {
				if err != nil {
					t.Fatalf("Begin(available parent) error = %v", err)
				}
				if target.reserve {
					if err := startChild(); !isKind(err, errs.KindStateConflict) {
						t.Fatalf("reservation after deletion unexpectedly proceeded: %v", err)
					}
					key := workqueue.TaskReservationKey(workexecution.Claim{ScopeID: environment.ID})
					if result, err := store.Get(ctx, key); err != nil || result.Entry != nil {
						t.Fatalf("losing reservation changed Environment exclusion: %+v/%v", result, err)
					}
				}
				return
			}
			if target.concurrent {
				if raceStore.before != nil || !isKind(err, errs.KindStateConflict) {
					t.Fatalf("concurrent child deletion did not fence parent: %v", err)
				}
			} else if !isKind(err, errs.KindResourceInUse) {
				t.Fatalf("Begin(%s deletion) error = %v, want resource.in_use", target.name, err)
			}
			for _, key := range []string{testhierarchydeletion.HierarchyDeletionTombstoneKey(string(target.kind), targetID)} {
				if result, getErr := store.Get(ctx, key); getErr != nil || result.Entry != nil {
					t.Fatalf("blocked %s deletion wrote %s = %#v/%v", target.name, key, result, getErr)
				}
			}
			if target.reserve {
				key := workqueue.TaskReservationKey(workexecution.Claim{ScopeID: environment.ID})
				if result, err := store.Get(ctx, key); err != nil || result.Entry == nil {
					t.Fatalf("winning reservation lost Environment exclusion: %+v/%v", result, err)
				}
			} else if _, err = journal.OperationByTask(ctx, child.TaskID); err != nil {
				t.Fatalf("child deletion authority lost: %v", err)
			}
		})
	}
}

func stageHierarchyReservationFixture(t *testing.T, store *memoryHierarchyStore, scope workexecution.Scope,
	at time.Time,
) workqueue.Change {
	t.Helper()
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Scope: scope, Actor: workexecution.OperatorActor, Action: workexecution.ActionDeploy,
		TargetID: ids.New(ids.KindReleaseGroup), TargetName: "fixture", AcceptedIntent: &intent,
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Hour),
	}
	raw, err := workqueue.EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	key := workqueue.TaskKey(task.ID)
	result, err := store.Transact(t.Context(), []testkeyvalue.Condition{{Key: key}},
		[]testkeyvalue.Mutation{{Type: testkeyvalue.MutationPut, Key: key, Value: raw}})
	if err != nil || !result.Succeeded {
		t.Fatalf("could not publish accepted Task: %+v/%v", result, err)
	}
	prepared := task
	prepared.Intent = workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	prepared.ExpectedItems = 1
	change, err := workqueue.PrepareAcceptedTaskReservation(
		workqueue.TaskSnapshot{Task: task, Revision: result.Revision},
		prepared,
		workexecution.Claim{ScopeID: scope.EnvironmentID},
	)
	if err != nil {
		t.Fatal(err)
	}
	promoted, err := workqueue.EncodeTask(prepared)
	if err != nil {
		t.Fatal(err)
	}
	change.Mutations = append(change.Mutations,
		testkeyvalue.Mutation{Type: testkeyvalue.MutationPut, Key: key, Value: promoted},
	)
	return change
}

type descendantDeletionRaceStore struct {
	*memoryHierarchyStore
	before func() error
}

func (store *descendantDeletionRaceStore) Transact(
	ctx context.Context, conditions []testkeyvalue.Condition, mutations []testkeyvalue.Mutation,
) (testkeyvalue.TransactionResult, error) {
	native := false
	for _, mutation := range mutations {
		if strings.Contains(mutation.Key, "/deletions/") {
			native = true
		}
	}
	if before := store.before; before != nil && native {
		store.before = nil
		if err := before(); err != nil {
			return testkeyvalue.TransactionResult{}, err
		}
	}
	return store.memoryHierarchyStore.Transact(ctx, conditions, mutations)
}
