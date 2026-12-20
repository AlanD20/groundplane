package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedRestoreStartRejectsLatePreparationRow(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, _ := nativeCutoverFixtureWithPublication(t,
		func(at time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			prior := testInput("8")
			plan.PriorRuntime, plan.PriorAbsence = &prior, nil
			return func(_ workexecution.Task, item workexecution.Item) (workqueue.Change, error) {
				authority := managedPostgresDormantCandidateTestAuthority(t, *plan, item, at)
				approved, err := CaptureManagedEndpointAuthority(*plan, authority)
				if err != nil {
					return workqueue.Change{}, err
				}
				return PrepareManagedEndpointPublication(item, *plan, authority, approved)
			}
		})
	markFixtureFirstVersion(store, managedEndpointAuthorityKey(ref.WorkID))
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	attempt, item, task := view.Attempt.Attempt, view.Work.Item.Item, view.Work.Task.Task
	attempt.StartedAt, item.Phase, task.Progress = nil, workexecution.Assigned, workexecution.Progress{Assigned: 1}
	update := func(key string, raw []byte, err error) keyvalue.Mutation {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw}
	}
	attemptRaw, attemptErr := workqueue.EncodeAttempt(attempt)
	itemRaw, itemErr := workqueue.EncodeItem(item)
	taskRaw, taskErr := workqueue.EncodeTask(task)
	assigned := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{
		update(workqueue.AttemptKey(attempt.ID), attemptRaw, attemptErr),
		update(workqueue.ItemKey(item.ID), itemRaw, itemErr),
		update(workqueue.TaskKey(task.ID), taskRaw, taskErr),
	}})
	if _, err := repository.PrepareInstanceStart(ctx, ref, assigned); err == nil ||
		!strings.Contains(err.Error(), "Managed PostgreSQL restore inputs differ") {
		t.Fatalf("unstarted Managed restore reached Start without its immutable input row: %v", err)
	}
	key := InstanceInputsKey(item.ID)
	late := store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: []byte("{}")}}},
	)
	markFixtureFirstVersion(store, key)
	if _, err := repository.PrepareInstanceStart(ctx, ref, late); err == nil ||
		!strings.Contains(err.Error(), "Managed PostgreSQL restore inputs differ") {
		t.Fatalf("late Managed input row passed the native Start boundary: %v", err)
	}
	if row := store.at(GrantKey(ref.WorkID, 1), store.revision); row != nil {
		t.Fatal("Managed Start validation wrote an effect grant")
	}
}

func TestManagedRestoreCanOnlyRequestPrivateCandidateAuthority(t *testing.T) {
	store, repository, ref, now := nativeCutoverFixtureWithPublication(t,
		func(at time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			prior := testInput("8")
			plan.PriorRuntime, plan.PriorAbsence = &prior, nil
			return func(_ workexecution.Task, item workexecution.Item) (workqueue.Change, error) {
				authority := managedPostgresDormantCandidateTestAuthority(t, *plan, item, at)
				approved, err := CaptureManagedEndpointAuthority(*plan, authority)
				if err != nil {
					return workqueue.Change{}, err
				}
				return PrepareManagedEndpointPublication(item, *plan, authority, approved)
			}
		})
	markFixtureFirstVersion(store, managedEndpointAuthorityKey(ref.WorkID))
	ctx := t.Context()
	if _, err := repository.PrepareInstanceGrant(ctx, ref, store.revision, 1, now); err == nil ||
		!strings.Contains(err.Error(), "Managed PostgreSQL restore inputs differ") {
		t.Fatalf("verification grant did not require its co-published Managed preparation: %v", err)
	}
	for sequence := uint64(2); sequence <= 7; sequence++ {
		if _, err := repository.PrepareInstanceGrant(ctx, ref, store.revision, sequence, now); err == nil ||
			!strings.Contains(err.Error(), "require private candidate verification") {
			t.Fatalf("Managed grant accepted sequence %d outside private verification: %v", sequence, err)
		}
		if store.at(GrantKey(ref.WorkID, sequence), store.revision) != nil {
			t.Fatalf("denied Managed grant wrote authority for sequence %d", sequence)
		}
	}
}

func TestManagedRestoreSubmissionRejectsReplacementOfReviewedTopology(t *testing.T) {
	now := time.Now().UTC()
	planID := ids.New(ids.KindPlan)
	at, err := ids.Timestamp(ids.KindPlan, planID)
	if err != nil {
		t.Fatal(err)
	}
	retained, primaryID, proxyID := ids.New(ids.KindVolume), ids.New(ids.KindService), ids.New(ids.KindService)
	plan := change.Plan{
		ID:              planID,
		Mode:            change.Managed,
		BackingProject:  ids.New(ids.KindProject),
		Environment:     ids.New(ids.KindEnvironment),
		Service:         ids.New(ids.KindService),
		PriorVolume:     retained,
		CandidateVolume: ids.New(ids.KindVolume),
	}
	owner := backingservices.BackupOwner{ReadRevision: 20}
	source := change.ManagedPostgresTopology{
		HostID: ids.New(ids.KindHost), RenderGeneration: 4, OwnerHeadRevision: 10, ServiceID: plan.Service,
		Primary: change.FenceTarget{
			Engine:           change.Postgres,
			ProjectID:        plan.BackingProject,
			EnvironmentID:    plan.Environment,
			ServiceID:        primaryID,
			ComposeName:      "gp-db-instance-" + strings.ToLower(primaryID),
			RenderGeneration: 4,
			AppliedPlanID:    planID,
			ContainerID:      strings.Repeat("a", 64),
			ImageID:          "sha256:" + strings.Repeat("b", 64),
			StartedAt:        now,
			DataVolumeID:     retained,
			DataVolumeKey:    "retained-data",
			RestartPolicy:    change.RestartPolicy{Name: "unless-stopped"},
		},
		PrimaryStorage: change.PostgresStorageIdentity{Device: 1, Inode: 2}, PrimaryArtifactID: ids.New(ids.KindConfig),
		PrimaryArtifactSHA256: strings.Repeat("c", 64), PrimaryEndpointID: strings.Repeat("d", 64),
		Proxy: change.ManagedEndpointProxy{ContainerID: strings.Repeat("1", 64), StartedAt: now,
			ServiceID: proxyID, ComposeName: "gp-db-proxy-" + strings.ToLower(proxyID),
			ImageID: "sha256:" + strings.Repeat("e", 64), AppliedPlanID: planID, RenderGeneration: 4},
		ConsumerNetwork: change.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("2", 64),
		},
		ConsumerEndpointID: strings.Repeat("3", 64), ConsumerIP: netip.MustParseAddr("10.91.1.3"),
		UpstreamNetwork: change.ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: strings.Repeat("4", 64)},
		UpstreamSubnet:  netip.MustParsePrefix("10.91.2.0/24"), ProxyUpstreamIP: netip.MustParseAddr("10.91.2.2"),
		ProxyUpstreamEndpointID: strings.Repeat("f", 64), ObservedAt: now.Add(time.Second),
		Route: backingendpoint.ManagedRoute{
			ReleaseID:  ids.New(ids.KindDeployment),
			Generation: 3,
			Upstream:   netip.MustParseAddr("10.91.2.3"),
		},
		SpareIP: netip.MustParseAddr("10.91.2.4"), Port: 5432,
	}
	manifest, err := backingendpoint.RenderManagedProxy(
		source.Route.ReleaseID,
		source.Route.Generation,
		source.Port,
		source.Route.Upstream,
	)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(manifest)
	source.ConfigSHA256 = hex.EncodeToString(digest[:])
	prior, err := source.Reference(planID)
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorRuntime = &prior
	installed := backingservices.ManagedPostgresInstallationSnapshot{Reference: prior, ReadRevision: owner.ReadRevision,
		Installation: backingservices.ManagedPostgresInstallation{Topology: source}}
	authority := change.ManagedEndpointAuthority{HostID: source.HostID, Proxy: source.Proxy,
		OriginalVolumeKey: source.Primary.DataVolumeKey,
		ConsumerNetwork:   source.ConsumerNetwork, ConsumerEndpointID: source.ConsumerEndpointID, ConsumerIP: source.ConsumerIP,
		UpstreamNetwork: source.UpstreamNetwork, CandidateRenderGeneration: 5,
		CandidateServiceID: ids.DeriveAt(ids.KindService, at, plan.ID, "managed-postgres-candidate"),
		Transition: backingendpoint.ManagedTransition{
			Before: source.Route,
			Port:   5432,
			After: backingendpoint.ManagedRoute{
				Upstream: source.SpareIP, ReleaseID: ids.DeriveAt(ids.KindDeployment, at, plan.ID, "managed-postgres-candidate-release"),
			},
		},
	}
	if _, err := captureManagedPostgresInstancePredecessor(plan, authority, owner, installed); err != nil {
		t.Fatal("submission lost the exact installed topology")
	}
	encoded, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := executionplan.OpenManagedPostgresPredecessor(plan, authority, encoded); err != nil ||
		opened.Primary != source.Primary || opened.PrimaryStorage != source.PrimaryStorage {
		t.Fatalf("reopened predecessor differs from the primary that was reviewed: %v", err)
	}
	differentStorage := source
	differentStorage.PrimaryStorage.Inode++
	tampered, err := json.Marshal(differentStorage)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionplan.OpenManagedPostgresPredecessor(plan, authority, tampered); err == nil {
		t.Fatal("reopened a substituted data inode with the original endpoint and approval")
	}
	for _, test := range []struct {
		name   string
		mutate func(*backingservices.ManagedPostgresInstallationSnapshot)
	}{
		{"new owner revision", func(s *backingservices.ManagedPostgresInstallationSnapshot) { s.ReadRevision++ }},
		{"restarted proxy", func(s *backingservices.ManagedPostgresInstallationSnapshot) {
			s.Installation.Topology.Proxy.StartedAt = now.Add(time.Second)
		}},
		{"new consumer endpoint", func(s *backingservices.ManagedPostgresInstallationSnapshot) {
			s.Installation.Topology.ConsumerEndpointID = strings.Repeat("5", 64)
		}},
		{"restored private bridge", func(s *backingservices.ManagedPostgresInstallationSnapshot) {
			s.Installation.Topology.UpstreamNetwork.DockerID = strings.Repeat("6", 64)
		}},
		{"rebound retained data volume", func(s *backingservices.ManagedPostgresInstallationSnapshot) {
			s.Installation.Topology.Primary.DataVolumeKey = "other-data"
		}},
		{"moved reserved candidate IP", func(s *backingservices.ManagedPostgresInstallationSnapshot) {
			s.Installation.Topology.SpareIP = netip.MustParseAddr("10.91.2.5")
		}},
		{"advanced serving route", func(s *backingservices.ManagedPostgresInstallationSnapshot) {
			s.Installation.Topology.Route.Generation++
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := installed
			test.mutate(&changed)
			if _, err := captureManagedPostgresInstancePredecessor(plan, authority, owner, changed); err == nil {
				t.Fatal("submission accepted a different installed endpoint")
			}
		})
	}
	owner.Volumes = []environmentprojection.EnvironmentVolumeIdentity{
		{ID: ids.New(ids.KindVolume), Key: "DB-" + plan.CandidateVolume},
	}
	if _, err := captureManagedPostgresInstancePredecessor(plan, authority, owner, installed); err == nil {
		t.Fatal("submission accepted a candidate that aliases existing storage")
	}
}
