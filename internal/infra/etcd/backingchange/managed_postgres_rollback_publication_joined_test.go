package backingchange

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackJoinedRuntimePublication(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, at := nativeCutoverFixture(t)
	base, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	direct, _ := rollbackJoinedSource(t, base.state.Plan, ref, at)
	seed, _, marker := seedRollbackJoinedSeam(t, store, repository, base, ref, direct, at)

	// Earlier phase receipts and the prior installed topology are fixture
	// inputs. Reuse the native running Task, claims, reservation and locks.
	attempt := seed.view.Attempt.Attempt
	saved, artifact := managedPublicationAssignment(t, attempt, base.state.Plan)
	_, approval, err := change.CaptureManagedPostgresRollbackAuthority(
		saved.Plan,
		saved.ForwardPlan,
		saved.ForwardCutover,
		saved.Endpoint,
		saved.Current,
		saved.Original,
		saved.OriginalFence.FinishedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	task, item := seed.view.Work.Task.Task, seed.view.Work.Item.Item
	attempt.Input, task.Intent, item.Input = approval, approval, &approval
	saved = stageManagedPublication(t, attempt, saved)
	before := saved.Switched
	observed := executionplan.ManagedPostgresRollbackServingObservation{
		GrantRevision: 38, DispatchRevision: 39, SwitchRevision: saved.SwitchRevision, SwitchProof: saved.SwitchProof,
		Readback: executionplan.ManagedPostgresRollbackServingReadback{
			OriginalContainerID: before.OriginalContainerID, OriginalStartedAt: before.OriginalStartedAt,
			OriginalEndpointID: before.OriginalEndpointID, ServerVersion: "16.13", PostmasterStartedAt: before.OriginalStartedAt,
			StableAlias: backingendpoint.New(
				saved.Original.ServiceID,
			), Route: before.Route, ConfigSHA256: before.ConfigSHA256,
			Policy: saved.Original.Primary.RestartPolicy, ObservedAt: before.ObservedAt.Add(3 * time.Second),
		},
	}
	effect, err := executionplan.ManagedPostgresRollbackServingEffect(saved)
	if err != nil {
		t.Fatal(err)
	}
	policyBefore := observed.Readback
	policyBefore.Policy = change.RestartPolicy{Name: "no"}
	policyBefore.ObservedAt = observed.Readback.ObservedAt.Add(-time.Second)
	policyAdmission := executionplan.ManagedPostgresRollbackServingAdmission{
		Effect: effect, Revision: observed.GrantRevision, AdmittedAt: before.ObservedAt.Add(time.Second),
		DispatchRevision: observed.DispatchRevision, Replay: true, Before: &policyBefore,
	}
	if err := executionplan.ValidateManagedPostgresRollbackServingObservation(attempt, saved, policyAdmission, policyBefore, observed); err != nil {
		t.Fatal(err)
	}
	for store.revision < 39 {
		store.commit(t, workqueue.Change{})
	}
	for _, row := range []struct {
		key string
		raw func() ([]byte, error)
	}{
		{workqueue.TaskKey(task.ID), func() ([]byte, error) { return workqueue.EncodeTask(task) }},
		{workqueue.AttemptKey(attempt.ID), func() ([]byte, error) { return workqueue.EncodeAttempt(attempt) }},
		{workqueue.ItemKey(item.ID), func() ([]byte, error) { return workqueue.EncodeItem(item) }},
		{workqueue.CheckpointKey(ref.AttemptID), func() ([]byte, error) {
			return recordcodec.Encode("execution_checkpoint", workexecution.Checkpoint{AttemptID: ref.AttemptID,
				Sequence: 4, StageID: postgresRollbackStageID(task, change.SwitchToOriginal), Evidence: saved.SwitchProof, RecordedAt: before.ObservedAt})
		}},
	} {
		raw, err := row.raw()
		if err != nil {
			t.Fatal(err)
		}
		putRollbackJoined(t, store, row.key, raw)
	}
	var consumers []workexecution.Scope
	for _, lock := range base.state.Locks {
		if lock.EnvironmentID == task.Scope.EnvironmentID {
			continue
		}
		environment, err := hierarchy.DecodeEnvironment(
			store.at(hierarchy.EnvironmentKey(lock.EnvironmentID), store.revision).Value,
		)
		if err != nil {
			t.Fatal(err)
		}
		project, err := hierarchy.DecodeProject(
			store.at(hierarchy.ProjectKey(environment.ProjectID), store.revision).Value,
		)
		if err != nil {
			t.Fatal(err)
		}
		consumers = append(
			consumers,
			workexecution.Scope{TenantID: project.TenantID, ProjectID: project.ID, EnvironmentID: lock.EnvironmentID},
		)
	}
	accepted, promoted := workexecution.CloneTask(task), workexecution.CloneTask(task)
	accepted.Intent, accepted.ExpectedItems, accepted.PublicationComplete, accepted.Progress = workexecution.Input{}, 0, false, workexecution.Progress{}
	promoted.PublicationComplete, promoted.Progress = false, workexecution.Progress{}
	reservations, err := workqueue.PrepareAcceptedBackingTaskReservation(
		workqueue.TaskSnapshot{Task: accepted, Revision: store.revision},
		promoted,
		consumers,
	)
	if err != nil {
		t.Fatal(err)
	}
	// Rebind fixture reservations and locks to the Managed approval at one revision.
	ownership := workqueue.Change{Mutations: reservations.Mutations}
	for _, lock := range base.state.Locks {
		key := hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID)
		ownership.Mutations = append(
			ownership.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: store.at(key, store.revision).Value},
		)
	}
	lockRevision := store.commit(t, ownership)
	plan := saved.ForwardPlan
	dir, err := environmentpath.Derive(
		environmentpath.DefaultVolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil {
		t.Fatal(err)
	}
	prior := saved.Original
	oldFence := PostgresFencePresent{
		ContainerID:     saved.OriginalFence.ContainerID,
		StartedAt:       saved.OriginalFence.StartedAt,
		FinishedAt:      saved.OriginalFence.FinishedAt,
		Storage:         saved.OriginalFence.Storage,
		Status:          "exited",
		RestartDisabled: true,
	}
	forward := seed.state.Forward
	priorRecord, err := postgresRetainedOwnerPublication(
		PostgresRetainedPhysical{RetiredBy: forward, Action: workexecution.ActionRestore,
			ForwardTaskID: forward.TaskID, ApprovedPlan: saved.ForwardCutover.Plan, FenceProof: saved.ForwardCutover.Receipts[1].Proof,
			ServingProof: saved.ForwardCutover.Receipts[5].Proof, PublishedAt: at.Add(-time.Minute), ProjectID: plan.BackingProject,
			EnvironmentID: plan.Environment, ServiceID: plan.Service, VolumeDirectory: dir, ServingVolumeAtCutover: plan.CandidateVolume,
			Volume:  change.RetainedPredecessorVolume{ID: prior.Primary.DataVolumeID, Key: prior.Primary.DataVolumeKey},
			Runtime: &prior.Primary, ManagedPredecessor: &prior, Fence: &oldFence, ArtifactSHA256: prior.PrimaryArtifactSHA256},
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, priorRecord)
	rollbackJoinedMarkVersions(store, priorRecord)
	readView := func() workqueue.ResumeView {
		t.Helper()
		view, err := repository.work.ReadResumeAt(
			ctx,
			ref.TaskID,
			ref.WorkID,
			ref.AttemptID,
			ref.Executor,
			store.revision,
		)
		if err != nil {
			t.Fatal(err)
		}
		return view
	}
	bound := managedPostgresRollbackAssignment{view: readView(), progress: saved.Progress, locks: base.state.Locks,
		stateRevision: lockRevision, source: ManagedPostgresRollbackSource{Forward: plan, ForwardAttempt: forward,
			Cutover: saved.ForwardCutover, Original: prior, Current: saved.Current, OriginalFence: oldFence}}
	recorded := observed.Readback.ObservedAt.Add(time.Second)
	key := managedPostgresRollbackServingKey(ref.WorkID)
	checkpoint, proof, err := prepareManagedPostgresRollbackCheckpoint(
		ref,
		bound,
		change.VerifyOriginalServing,
		5,
		recorded,
		[]keyvalue.Condition{{Key: key}},
		key,
		managedPostgresRollbackServingKind,
		storedManagedPostgresRollbackServing{Attempt: environmentprojection.BackingPostgresRollbackAttempt(ref),
			Observation: observed, RecordedAt: recorded},
	)
	if err != nil {
		t.Fatal(err)
	}
	saved.ServingRevision = store.commit(t, checkpoint)
	rollbackJoinedMarkVersions(store, checkpoint)
	saved.ReadRevision, saved.CheckpointRevision = saved.ServingRevision, saved.ServingRevision
	saved.Serving, saved.ServingProof = &observed, proof
	bound.view = readView()
	finish, err := repository.work.ReadCompletionAt(ctx, bound.view)
	if err != nil {
		t.Fatal(err)
	}
	finish.At, finish.Result = recorded.Add(
		time.Second,
	), workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		EffectsSettled: true,
		Evidence:       proof,
	}
	_, terminal, err := workexecution.Finish(item, attempt, finish.Result, finish.At)
	if err != nil {
		t.Fatal(err)
	}
	work, err := workqueue.PrepareCompletion(finish)
	if err != nil {
		t.Fatal(err)
	}
	compiled, _ := rollbackJoinedDesired(t, store, seed, ref, marker)
	compiled.RenderGeneration = saved.Current.RenderGeneration + 1
	compiled.DesiredServices[0].BackingNetworkID = prior.ConsumerNetwork.ID
	compiled.DesiredZones = []environmentprojection.EnvironmentZoneProjection{{EnvironmentID: plan.Environment,
		Desired: core.Zone{
			ID:        prior.ConsumerNetwork.ID,
			Name:      "backing",
			Subnet:    "10.91.1.0/28",
			OwnerKind: core.ZoneOwnerBackingProject,
			OwnerID:   plan.BackingProject,
		}}}
	applied := compiled
	applied.ComposeArtifact = artifact
	applied.BackingRuntime, err = environmentprojection.NewBackingManagedPostgresRollbackReceipt(
		artifact,
		strings.Repeat("a", 64),
		terminal,
		*bound.view.Checkpoint.Record,
		environmentprojection.BackingManagedPostgresRollbackRuntimeReceipt{
			TaskCreatedAt: task.CreatedAt,
			Assignment:    saved,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := backingpostgresruntime.FromManagedRollback(applied)
	if err != nil {
		t.Fatal(err)
	}
	runtimeKey := backingpostgresruntime.Key(plan.Environment, plan.Service)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(plan.Environment)
	checkpointKey := workqueue.CheckpointKey(ref.AttemptID)
	guards := []keyvalue.Condition{
		{Key: key, ModRevision: saved.ServingRevision},
		{Key: checkpointKey, ModRevision: saved.ServingRevision},
		{
			Key:         runtimeKey,
			ModRevision: store.at(runtimeKey, store.revision).ModRevision,
		},
		{Key: appliedKey, ModRevision: store.at(appliedKey, store.revision).ModRevision},
	}
	records, err := repository.prepareManagedPostgresRollbackPublicationRecords(
		ctx,
		ref,
		managedPostgresRollbackSettlement{bound: bound, assignment: saved, guards: guards},
		compiled,
		applied,
		runtime,
	)
	if err != nil {
		t.Fatal(err)
	}
	originalVolume, err := repository.prepareManagedPostgresRollbackRetention(ctx, ref, bound, saved, terminal, dir)
	if err != nil {
		t.Fatal(err)
	}
	locks, err := repository.prepareOwnedLockRelease(
		ctx,
		snapshot{view: bound.view, state: storedState{Locks: bound.locks, LockRevision: bound.stateRevision}},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	headKey := blueprints.EnvironmentBlueprintHeadKey(plan.Environment)
	headRevision := store.at(headKey, store.revision).ModRevision
	envRevision := store.at(hierarchy.EnvironmentKey(plan.Environment), store.revision).ModRevision
	input, err := environmentprojection.NewEnvironmentDesiredInput(plan.Environment, task.ID, compiled.RenderGeneration,
		core.BlueprintDesiredInput{NormalizedCompose: compiled.NormalizedCompose, NetworkPool: "172.30.0.0/16"})
	if err != nil {
		t.Fatal(err)
	}
	owned, err := environmentprojection.OwnedIdentitiesFromProjection(compiled)
	if err != nil {
		t.Fatal(err)
	}
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(compiled)
	if err != nil {
		t.Fatal(err)
	}
	captured, err := desiredauthoring.PrepareValues(
		input,
		&compiled,
		owned,
		marker,
		forward.TaskID,
		headRevision,
		envRevision,
		dependency,
	)
	if err != nil {
		t.Fatal(err)
	}
	guards = append(guards, keyvalue.Condition{Key: headKey, ModRevision: headRevision})
	desired := workqueue.Change{Conditions: captured.Conditions, Mutations: captured.Mutations}
	if err := validateInstanceRestoreDesiredPublication(compiled, desired, guards); err != nil {
		t.Fatal(err)
	}
	publication, err := workqueue.JoinChanges(
		work,
		records,
		originalVolume,
		locks,
		workqueue.Change{Conditions: guards},
		desired,
	)
	if err != nil {
		t.Fatal(err)
	}
	budget, err := (&rollbackZeroEffectStore{store}).MeasureTransaction(
		ctx,
		publication.Conditions,
		publication.Mutations,
	)
	if err != nil || budget.Operations > 128 || budget.Bytes > keyvalue.MaximumBytes {
		t.Fatalf("managed rollback transaction exceeds recovery budget: %+v, %v", budget, err)
	}
	t.Logf(
		"managed rollback fragment: %d compare/mutation operations, %d key/value bytes",
		budget.Operations,
		budget.Bytes,
	)
	races := []string{key, checkpointKey, appliedKey, headKey, priorRecord.Mutations[0].Key}
	for _, lock := range base.state.Locks {
		races = append(races, hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID))
	}
	for _, changed := range races {
		race := forkRollbackJoinedStore(store)
		putRollbackJoined(t, race, changed, race.at(changed, race.revision).Value)
		previousHead := race.at(headKey, race.revision).ModRevision
		result, err := race.Transact(ctx, publication.Conditions, publication.Mutations)
		if err != nil || result.Succeeded ||
			race.at(managedPostgresRollbackPublicationKey(ref.WorkID), race.revision) != nil ||
			race.at(workqueue.AttemptKey(ref.AttemptID), race.revision).ModRevision != bound.view.Attempt.Revision ||
			race.at(headKey, race.revision).ModRevision != previousHead {
			t.Fatalf("CAS race on %s partly published rollback: %+v, %v", changed, result, err)
		}
	}
	committed := store.commit(t, publication)
	for _, changed := range []string{runtimeKey, appliedKey, headKey, managedPostgresRollbackPublicationKey(ref.WorkID),
		workqueue.AttemptKey(ref.AttemptID), priorRecord.Mutations[0].Key,
		PostgresRetainedPhysicalKey(plan.Environment, plan.CandidateVolume, ref.WorkID)} {
		if row := store.at(changed, committed); row == nil || row.ModRevision != committed {
			t.Fatalf("rollback failed to publish %s atomically", changed)
		}
	}
	active, err := backingpostgresruntime.Decode(store.at(runtimeKey, committed).Value)
	if err != nil || active.ManagedRollback == nil || !bytes.Equal(active.Artifact, artifact) {
		t.Fatalf("new logical generation lost the original physical runtime: %v", err)
	}
	consumedKey := priorRecord.Mutations[0].Key
	consumed, err := decode[PostgresRetainedPhysical](
		postgresRetainedPhysicalKind,
		store.at(consumedKey, committed),
		consumedKey,
		committed,
	)
	if err != nil || consumed.ReactivatedBy == nil || *consumed.ReactivatedBy != ref ||
		consumed.ReactivationProof == nil || *consumed.ReactivationProof != proof {
		t.Fatalf("original Volume custody did not change under the serving proof: %v", err)
	}
	retiredKey := PostgresRetainedPhysicalKey(plan.Environment, plan.CandidateVolume, ref.WorkID)
	retired, err := decode[PostgresRetainedPhysical](
		postgresRetainedPhysicalKind,
		store.at(retiredKey, committed),
		retiredKey,
		committed,
	)
	if err != nil || retired.Fence == nil || retired.Fence.Storage != saved.Fenced.Candidate.Storage ||
		retired.ManagedPredecessor == nil || *retired.ManagedPredecessor != saved.Current {
		t.Fatalf("fenced replacement did not retain the exact retired data inode: %v", err)
	}
	for _, lock := range base.state.Locks {
		if store.at(hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID), committed) != nil {
			t.Fatalf("native completion kept the lock on %s", lock.EnvironmentID)
		}
	}
}

func managedPublicationAssignment(
	t *testing.T,
	attempt workexecution.Attempt,
	forward change.Plan,
) (executionplan.ManagedPostgresRollbackAssignment, []byte) {
	t.Helper()
	forward.Mode, forward.Maintenance, forward.EndpointEpoch, forward.PriorAbsence = change.Managed, false, 5, nil
	past := attempt.StartedAt.Add(-time.Hour)
	docker := func(value string) string { return strings.Repeat(value, 64) }
	target := change.FenceTarget{
		Engine:           change.Postgres,
		ProjectID:        forward.BackingProject,
		EnvironmentID:    forward.Environment,
		ServiceID:        ids.New(ids.KindService),
		ContainerID:      docker("f"),
		AppliedPlanID:    ids.New(ids.KindPlan),
		RenderGeneration: 7,
		StartedAt:        past,
		ImageID:          "sha256:" + docker("a"),
		DataVolumeID:     forward.PriorVolume,
		DataVolumeKey:    "retained",
		RestartPolicy:    change.RestartPolicy{Name: "unless-stopped"},
	}
	target.ComposeName = "gp-db-instance-" + strings.ToLower(target.ServiceID)
	artifact := publicationFixtureRetainedArtifact(t, target, ids.New(ids.KindNetwork))
	socket := postgres16protocol.SocketVolume{EnvironmentID: target.EnvironmentID, ServiceID: target.ServiceID}
	yaml := strings.Replace(string(artifact.CanonicalYaml), "  postgres:", "  "+target.ComposeName+":", 1)
	yaml = strings.Replace(
		yaml,
		"networks:\n  backing:",
		"      - {type: volume, source: gp-postgres-socket, target: /var/run/postgresql, volume: {nocopy: true}}\nnetworks:\n  backing:",
		1,
	)
	yaml += fmt.Sprintf(
		"  gp-postgres-socket:\n    name: %s\n    driver: local\n    labels:\n      com.groundplane.managed: \"true\"\n      com.groundplane.kind: postgres-backup-socket\n      com.groundplane.environment-id: %s\n      com.groundplane.service-id: %s\n",
		socket.DockerName(),
		target.EnvironmentID,
		target.ServiceID,
	)
	artifact.CanonicalYaml = []byte(yaml)
	digest := sha256.Sum256(artifact.CanonicalYaml)
	artifact.YamlSha256 = digest[:]
	retained, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	retainedDigest := sha256.Sum256(retained)
	proxy := ids.New(ids.KindService)
	original := change.ManagedPostgresTopology{ServiceID: forward.Service, HostID: attempt.Executor.HostID,
		OwnerHeadRevision: 7, RenderGeneration: 7, Port: 5432, Primary: target,
		PrimaryStorage: change.PostgresStorageIdentity{Device: 2, Inode: 3}, PrimaryArtifactID: artifact.ArtifactId,
		PrimaryArtifactSHA256: hex.EncodeToString(retainedDigest[:]), PrimaryEndpointID: docker("1"),
		Proxy: change.ManagedEndpointProxy{ServiceID: proxy, ComposeName: "gp-db-proxy-" + strings.ToLower(proxy),
			ContainerID: docker(
				"2",
			), ImageID: "sha256:" + docker("3"), AppliedPlanID: ids.New(ids.KindPlan), RenderGeneration: 7, StartedAt: past},
		ConsumerNetwork:    change.ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: docker("4")},
		ConsumerEndpointID: docker("5"), ConsumerIP: netip.MustParseAddr("10.91.1.3"),
		UpstreamNetwork: change.ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: docker("6")},
		UpstreamSubnet:  netip.MustParsePrefix("10.91.2.0/28"), ProxyUpstreamIP: netip.MustParseAddr("10.91.2.2"),
		ProxyUpstreamEndpointID: docker(
			"7",
		), SpareIP: netip.MustParseAddr("10.91.2.4"), ObservedAt: past.Add(time.Minute),
		Route: backingendpoint.ManagedRoute{
			ReleaseID:  ids.New(ids.KindDeployment),
			Generation: 5,
			Upstream:   netip.MustParseAddr("10.91.2.3"),
		},
	}
	original.ConfigSHA256 = managedPublicationConfigDigest(t, original)
	prior, err := original.Reference(original.Primary.AppliedPlanID)
	if err != nil {
		t.Fatal(err)
	}
	forward.PriorRuntime = &prior
	current := original
	current.OwnerHeadRevision, current.RenderGeneration = 11, 8
	current.Primary.ServiceID = ids.New(ids.KindService)
	current.Primary.ComposeName = "gp-db-instance-" + strings.ToLower(current.Primary.ServiceID)
	current.Primary.StartedAt, current.ObservedAt = past.Add(10*time.Minute), past.Add(11*time.Minute)
	current.Primary.AppliedPlanID, current.Primary.RenderGeneration = forward.ID, 8
	current.Primary.ContainerID, current.PrimaryEndpointID = docker("8"), docker("9")
	current.Primary.DataVolumeID, current.Primary.DataVolumeKey = forward.CandidateVolume, "candidate"
	current.PrimaryArtifactID, current.PrimaryArtifactSHA256 = ids.New(ids.KindConfig), docker("b")
	current.PrimaryStorage.Inode++
	current.Route = backingendpoint.ManagedRoute{
		ReleaseID:  ids.New(ids.KindDeployment),
		Generation: 6,
		Upstream:   original.SpareIP,
	}
	current.SpareIP = original.Route.Upstream
	current.ConfigSHA256 = managedPublicationConfigDigest(t, current)

	ref, err := forward.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := forward.NewCutover(ref)
	if err != nil {
		t.Fatal(err)
	}
	candidate := change.RuntimeGeneration{Runtime: testInput("c"), VolumeID: forward.CandidateVolume}
	for range 6 {
		cutover, err = cutover.Begin(forward)
		if err != nil {
			t.Fatal(err)
		}
		receipt := change.Receipt{Effect: *cutover.Pending, Observed: cutover.Pending.Target, Proof: ref,
			ObservedEndpointEpoch: cutover.Pending.EndpointEpoch}
		if receipt.Effect.Step == change.VerifyCandidate {
			receipt.Observed, receipt.Proof = candidate, candidate.Runtime
		}
		cutover, err = cutover.Acknowledge(forward, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	endpoint := change.ManagedEndpointAuthority{Plan: ref, HostID: original.HostID,
		Original: change.RuntimeGeneration{
			Runtime:  prior,
			VolumeID: original.Primary.DataVolumeID,
		}, OriginalVolumeKey: original.Primary.DataVolumeKey,
		CandidateInput: forward.CandidateInput, CandidateVolumeID: forward.CandidateVolume, CandidateServiceID: current.Primary.ServiceID,
		CandidateComposeName: current.Primary.ComposeName, CandidateRenderGeneration: current.Primary.RenderGeneration,
		Proxy: original.Proxy, ConsumerNetwork: original.ConsumerNetwork, ConsumerEndpointID: original.ConsumerEndpointID,
		ConsumerIP: original.ConsumerIP, UpstreamNetwork: original.UpstreamNetwork,
		Transition: backingendpoint.ManagedTransition{
			ServiceID: forward.Service,
			Port:      5432,
			Before:    original.Route,
			After:     current.Route,
		},
	}
	plan, err := change.PlanRollback(forward, cutover, change.RollbackRequest{ID: ids.New(ids.KindPlan),
		Retained: endpoint.Original, EndpointEpoch: current.Route.Generation, DiscardCandidateWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	fence := executionplan.PostgresRollbackFencedRuntime{
		ContainerID: original.Primary.ContainerID,
		StartedAt:   original.Primary.StartedAt,
		FinishedAt:  past.Add(5 * time.Minute),
		Storage:     original.PrimaryStorage,
	}
	authority, _, err := change.CaptureManagedPostgresRollbackAuthority(
		plan,
		forward,
		cutover,
		endpoint,
		current,
		original,
		fence.FinishedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	rollback, err := plan.NewCutover(authority.Plan)
	if err != nil {
		t.Fatal(err)
	}
	return executionplan.ManagedPostgresRollbackAssignment{
		Plan:           plan,
		ForwardPlan:    forward,
		ForwardCutover: cutover,
		Authority:      authority,
		Endpoint:       endpoint,
		Current:        current,
		Original:       original,
		OriginalFence:  fence,
		Progress:       rollback,
		ReadRevision:   30,
		StateRevision:  20,
	}, retained
}

func managedPublicationConfigDigest(t *testing.T, topology change.ManagedPostgresTopology) string {
	t.Helper()
	raw, err := backingendpoint.RenderManagedProxy(
		topology.Route.ReleaseID,
		topology.Route.Generation,
		topology.Port,
		topology.Route.Upstream,
	)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func managedPublicationEnvoyFixture(t *testing.T, topology change.ManagedPostgresTopology) []byte {
	t.Helper()
	manifest, err := backingendpoint.RenderManagedProxy(
		topology.Route.ReleaseID,
		topology.Route.Generation,
		topology.Port,
		topology.Route.Upstream,
	)
	if err != nil {
		t.Fatal(err)
	}
	source, err := serviceproxy.PrepareRuntimeSource(serviceproxy.Envoy, manifest)
	if err != nil {
		t.Fatal(err)
	}
	var bootstrap struct {
		Static struct {
			Listeners []json.RawMessage `json:"listeners"`
		} `json:"static_resources"`
	}
	var discovery struct {
		Resources []json.RawMessage `json:"resources"`
		Version   string            `json:"version_info"`
	}
	if json.Unmarshal(source.Bootstrap, &bootstrap) != nil || len(bootstrap.Static.Listeners) != 1 ||
		json.Unmarshal(source.Discovery, &discovery) != nil || len(discovery.Resources) != 1 {
		t.Fatal("could not assemble valid one-listener Envoy readback")
	}
	listener := `{"@type":"type.googleapis.com/envoy.config.listener.v3.Listener",` + string(
		bootstrap.Static.Listeners[0][1:],
	)
	body := fmt.Sprintf(
		`{"configs":[{"@type":"type.googleapis.com/envoy.admin.v3.ClustersConfigDump","version_info":%q,"dynamic_active_clusters":[{"version_info":%q,"cluster":%s}]},{"@type":"type.googleapis.com/envoy.admin.v3.ListenersConfigDump","static_listeners":[{"listener":%s}]}]}`,
		discovery.Version,
		discovery.Version,
		discovery.Resources[0],
		listener,
	)
	admin := fmt.Appendf(nil, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	return bytes.Join([][]byte{manifest, source.Bootstrap, source.Discovery, admin}, []byte{'\n'})
}

func managedPublicationFenced(
	t *testing.T,
	attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
) (executionplan.ManagedPostgresRollbackAssignment, executionplan.ManagedPostgresRollbackFenceAdmission, executionplan.ManagedPostgresRollbackFencedObservation) {
	t.Helper()
	observed := executionplan.ManagedPostgresRollbackPreflightObservation{
		CurrentContainerID: saved.Current.Primary.ContainerID,
		CurrentStartedAt:   saved.Current.Primary.StartedAt,
		CurrentStorage:     saved.Current.PrimaryStorage,
		OriginalStorage:    saved.Original.PrimaryStorage,
		OriginalFence:      saved.OriginalFence,
		EnvoyReadback:      managedPublicationEnvoyFixture(t, saved.Current),
		ObservedAt:         attempt.StartedAt.Add(time.Second),
	}
	preflight, err := executionplan.ValidateManagedPostgresRollbackPreflight(attempt, saved, observed)
	if err != nil {
		t.Fatal(err)
	}
	saved.Preflight, saved.PreflightRevision = &observed, 24
	pending, err := saved.Progress.Begin(saved.Plan)
	if err != nil {
		t.Fatal(err)
	}
	grant := executionplan.ManagedPostgresRollbackFenceAdmission{
		Effect:     *pending.Pending,
		Revision:   25,
		AdmittedAt: observed.ObservedAt.Add(time.Second),
	}
	route := saved.Current.Route.Generation
	report := executionplan.ManagedPostgresRollbackFencedObservation{
		GrantRevision:     grant.Revision,
		PreflightEvidence: preflight,
		Original:          saved.OriginalFence,
		Candidate: executionplan.PostgresRollbackFencedRuntime{ContainerID: saved.Current.Primary.ContainerID,
			StartedAt: saved.Current.Primary.StartedAt, FinishedAt: grant.AdmittedAt.Add(time.Second), Storage: saved.Current.PrimaryStorage},
		Route: backingendpoint.ManagedObservation{
			ActiveGeneration:  route,
			RestartGeneration: route,
			SavedGeneration:   route,
		},
		ConfigSHA256: saved.Current.ConfigSHA256,
		ObservedAt:   grant.AdmittedAt.Add(2 * time.Second),
	}
	return saved, grant, report
}

func stageManagedPublication(
	t *testing.T,
	attempt workexecution.Attempt,
	selected executionplan.ManagedPostgresRollbackAssignment,
) executionplan.ManagedPostgresRollbackAssignment {
	t.Helper()
	saved, _, fenced := managedPublicationFenced(t, attempt, selected)
	saved.FenceRevision, saved.FenceProof, saved.Fenced = 28, workexecution.Input{
		ID:     attempt.Input.ID,
		SHA256: strings.Repeat("e", 64),
	}, &fenced
	saved.OriginalVerificationRevision = 30
	saved.OriginalVerificationProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("d", 64)}
	saved.OriginalVerified = &executionplan.ManagedPostgresRollbackOriginalObservation{
		FenceRevision:          saved.FenceRevision,
		FenceProof:             saved.FenceProof,
		OriginalImageID:        saved.Original.Primary.ImageID,
		OriginalArtifactSHA256: saved.Original.PrimaryArtifactSHA256,
		Route:                  fenced.Route,
		ObservedAt:             fenced.ObservedAt.Add(time.Second),
	}
	start := saved.OriginalVerified.ObservedAt.Add(time.Second)
	saved.Started = &executionplan.ManagedPostgresRollbackStartedObservation{
		GrantRevision:        31,
		VerificationRevision: 30,
		VerificationProof:    saved.OriginalVerificationProof,
		OriginalContainerID:  saved.Original.Primary.ContainerID,
		OriginalStartedAt:    start,
		OriginalEndpointID:   strings.Repeat("f", 64),
		OriginalStorage:      saved.Original.PrimaryStorage,
		Candidate:            fenced.Candidate,
		Route:                fenced.Route,
		ObservedAt:           start.Add(time.Second),
	}
	saved.StartedRevision, saved.StartedProof = 33, workexecution.Input{
		ID:     attempt.Input.ID,
		SHA256: strings.Repeat("c", 64),
	}
	sealed, err := saved.Authority.Reverse.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest, route := sealed.AfterDigest(), saved.Authority.Reverse.After.Generation
	saved.Switched = &executionplan.ManagedPostgresRollbackSwitchObservation{
		GrantRevision:       34,
		DispatchRevision:    35,
		StartedRevision:     33,
		StartedProof:        saved.StartedProof,
		OriginalContainerID: saved.Started.OriginalContainerID,
		OriginalStartedAt:   start,
		OriginalEndpointID:  saved.Started.OriginalEndpointID,
		Route: backingendpoint.ManagedObservation{
			ActiveGeneration:  route,
			RestartGeneration: route,
			SavedGeneration:   route,
		},
		ConfigSHA256: hex.EncodeToString(digest[:]),
		ObservedAt:   saved.Started.ObservedAt.Add(time.Second),
	}
	saved.ReadRevision, saved.CheckpointRevision, saved.SwitchRevision = 37, 37, 37
	saved.SwitchProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("b", 64)}
	return saved
}
