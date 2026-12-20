package backingservices

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRecoveryRefreshRetainsPromotionAndPrevious(t *testing.T) {
	t.Parallel()
	for _, promote := range []bool{false, true} {
		name := "initial install"
		if promote {
			name = "promoted install"
		}
		t.Run(name, func(t *testing.T) {
			base, promotion := managedPromotionFixture(t)
			old := base.Installation.Topology
			key := ManagedPostgresInstallationKey(old.Primary.ProjectID)
			store := &managedPromotionTestReader{revision: base.Revision, rows: make(map[string]*keyvalue.KeyValue)}
			ownerHead, expectedPrevious := old.OwnerHeadRevision, (*ManagedPostgresPreviousInstallation)(nil)
			var logicalPromotion int64
			if promote {
				next, err := managedPromotedPostgresTopology(promotion)
				if err != nil {
					t.Fatal(err)
				}
				prepared, err := prepareManagedPostgresPromotionChange(
					base,
					promotion,
					next,
					ManagedPostgresPromotionInput{
						AttemptGuard: keyvalue.Condition{
							Key:         workqueue.AttemptKey(promotion.Terminal.ID),
							ModRevision: 15,
						},
						SwitchGuard:  keyvalue.Condition{Key: "/switch", ModRevision: promotion.SwitchRevision},
						ServingGuard: keyvalue.Condition{Key: "/serving", ModRevision: promotion.ServingRevision},
						RestartGuard: keyvalue.Condition{Key: "/restart", ModRevision: promotion.RestartRevision},
					},
				)
				if err != nil {
					t.Fatal(err)
				}
				logicalPromotion = 40
				managedRecoveryCommit(store, prepared, logicalPromotion)
				store.rows[key].Version = 2
				old, ownerHead, expectedPrevious = next, logicalPromotion, &promotion.Previous
			} else {
				raw, err := recordcodec.Encode(managedPostgresInstallKind, base.Installation)
				if err != nil {
					t.Fatal(err)
				}
				store.rows[key] = &keyvalue.KeyValue{Key: key, ModRevision: base.Revision, Version: 1, Value: raw}
			}
			repository, err := NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			owner := BackupOwner{
				Record: Record{ProjectID: old.Primary.ProjectID, EnvironmentID: old.Primary.EnvironmentID,
					ServiceID: old.ServiceID, BackingNetworkID: old.ConsumerNetwork.ID},
				Adapter:          "postgres",
				AdapterVersion:   "16",
				RenderGeneration: old.RenderGeneration,
				ReadRevision:     store.revision,
				Volumes: []environmentprojection.EnvironmentVolumeIdentity{
					{ID: old.Primary.DataVolumeID, Key: old.Primary.DataVolumeKey},
				},
				Conditions: []keyvalue.Condition{
					{Key: blueprints.EnvironmentBlueprintHeadKey(old.Primary.EnvironmentID), ModRevision: ownerHead},
				},
			}
			for index := range 2 {
				before, err := repository.ReadManagedPostgresInstallation(t.Context(), owner)
				if err != nil {
					t.Fatal(err)
				}
				input := managedRecoveryFixture(t, before, store)
				owner.ReadRevision = store.revision
				wrong := input
				wrong.Topology.Primary.RestartPolicy = backingchange.RestartPolicy{Name: "no"}
				if _, err := repository.PrepareManagedPostgresRecovery(t.Context(), owner, wrong); err == nil {
					t.Fatal("accepted temporary restart policy as final installed policy")
				}
				wrong = input
				wrong.Topology.PrimaryStorage.Inode++
				if _, err := repository.PrepareManagedPostgresRecovery(t.Context(), owner, wrong); err == nil {
					t.Fatal("accepted different primary storage for a physical refresh")
				}
				wrong = input
				wrong.PolicyProof.SHA256 = strings.Repeat("e", 64)
				if _, err := repository.PrepareManagedPostgresRecovery(t.Context(), owner, wrong); err == nil {
					t.Fatal("accepted a different policy receipt")
				}
				refreshed, err := repository.PrepareManagedPostgresRecovery(t.Context(), owner, input)
				if err != nil {
					t.Fatal(err)
				}
				witness := ManagedPostgresRecoveryKey(owner.ProjectID, input.Forward.TaskID)
				if !slices.Contains(refreshed.Conditions, keyvalue.Condition{Key: key, ModRevision: before.Revision}) ||
					!slices.Contains(refreshed.Conditions, keyvalue.Condition{Key: witness}) ||
					!slices.Contains(refreshed.Conditions, input.PolicyGuard) {
					t.Fatal("refresh lost installed owner or exact policy receipt comparisons")
				}
				managedRecoveryCommit(store, refreshed, owner.ReadRevision+1)
				owner.ReadRevision = store.revision
				if index > 0 {
					delete(store.rows, ManagedPostgresRecoveryKey(owner.ProjectID, before.Installation.RecoveryTaskID))
				}
				current, err := repository.ReadManagedPostgresInstallation(t.Context(), owner)
				if err != nil || current.Installation.Topology != input.Topology ||
					current.Version != before.Version+1 ||
					current.Revision != owner.ReadRevision ||
					current.Reference == before.Reference ||
					current.PromotionRevision != logicalPromotion ||
					current.Installation.PromotionTaskID != before.Installation.PromotionTaskID ||
					!matchesManagedPostgresRecoveryPrevious(current.Previous, expectedPrevious) {
					t.Fatalf("refreshed primary or retained promotion provenance was lost: %v", err)
				}
				store.rows[witness].ModRevision--
				if _, err := repository.ReadManagedPostgresInstallation(t.Context(), owner); err == nil {
					t.Fatal("trusted a recovery record written separately from the installed topology")
				}
				store.rows[witness].ModRevision++
			}
		})
	}
}

func matchesManagedPostgresRecoveryPrevious(left, right *ManagedPostgresPreviousInstallation) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

func managedRecoveryFixture(t *testing.T, before ManagedPostgresInstallationSnapshot,
	store *managedPromotionTestReader,
) ManagedPostgresRecoveryInput {
	t.Helper()
	topology := before.Installation.Topology
	start := topology.ObservedAt.Add(time.Minute)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Direction:  workexecution.Forward,
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("e", 64)},
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     topology.HostID,
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		AssignedAt: start,
		StartedAt:  &start,
		Deadline:   start.Add(time.Minute),
	}
	topology.Primary.StartedAt, topology.ObservedAt = attempt.Deadline.Add(
		time.Minute,
	), attempt.Deadline.Add(
		2*time.Minute,
	)
	topology.PrimaryEndpointID = strings.Repeat("9", 64)
	replacement := attempt.Executor
	replacement.Generation++
	policy := []byte("committed, exact restoration of the prior restart policy")
	input := ManagedPostgresRecoveryInput{
		Forward:        attempt,
		Replacement:    replacement,
		PriorReference: before.Reference,
		PriorRevision:  before.Revision,
		Topology:       topology,
		PolicyProof:    workexecution.Input{ID: attempt.Input.ID, SHA256: managedPromotionSHA(policy)},
		WorkGuard: keyvalue.Condition{
			Key:         workqueue.ItemKey(attempt.WorkItemID),
			ModRevision: before.Revision + 1,
		},
		AttemptGuard: keyvalue.Condition{Key: workqueue.AttemptKey(attempt.ID), ModRevision: before.Revision + 1},
		RetiredGuard: keyvalue.Condition{Key: attempt.ID + "/retired", ModRevision: before.Revision + 2},
		StartGuard:   keyvalue.Condition{Key: attempt.ID + "/start", ModRevision: before.Revision + 3},
		PolicyGuard:  keyvalue.Condition{Key: attempt.ID + "/policy", ModRevision: before.Revision + 4},
	}
	work := workexecution.Item{
		ID:              attempt.WorkItemID,
		TaskID:          attempt.TaskID,
		Operation:       workexecution.BackingChange,
		TargetID:        topology.ServiceID,
		Placement:       workexecution.Placement{Executor: workexecution.Agent, HostID: topology.HostID},
		Claims:          []workexecution.Claim{{HostID: topology.HostID, ScopeID: topology.ServiceID}},
		Input:           &attempt.Input,
		Phase:           workexecution.Running,
		ActiveAttemptID: attempt.ID,
		AttemptNumber:   attempt.Number,
		Cleanup:         workexecution.CleanupNone,
		CreatedAt:       start,
		UpdatedAt:       start,
		Deadline:        attempt.Deadline,
	}
	workRaw, err := workqueue.EncodeItem(work)
	if err != nil {
		t.Fatal(err)
	}
	attemptRaw, err := workqueue.EncodeAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range []struct {
		guard keyvalue.Condition
		raw   []byte
	}{{input.WorkGuard, workRaw}, {input.AttemptGuard, attemptRaw}, {input.RetiredGuard, []byte("retired")},
		{input.StartGuard, []byte("start")}, {input.PolicyGuard, policy}} {
		store.rows[record.guard.Key] = &keyvalue.KeyValue{
			Key:         record.guard.Key,
			ModRevision: record.guard.ModRevision,
			Version:     1,
			Value:       record.raw,
		}
	}
	store.revision = input.PolicyGuard.ModRevision
	return input
}

func managedRecoveryCommit(store *managedPromotionTestReader, change workqueue.Change, revision int64) {
	for _, mutation := range change.Mutations {
		version := int64(1)
		if previous := store.rows[mutation.Key]; previous != nil {
			version = previous.Version + 1
		}
		store.rows[mutation.Key] = &keyvalue.KeyValue{
			Key:         mutation.Key,
			ModRevision: revision,
			Version:     version,
			Value:       mutation.Value,
		}
	}
	store.revision = revision
}
