package backingchange

import (
	"crypto/sha256"
	"encoding/base64"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLFenceDurableActionsBindRestartExclusionAndLogBaseline(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.revision
	target := mySQLFenceTestTarget(now)
	const uuid = "11111111-2222-3333-4444-555555555555"
	disabled := change.MySQLFenceActionRequest{
		GrantRevision: grantRevision,
		Action:        change.MySQLFenceDisableRestart,
		Target:        target,
		Storage:       change.MySQLFenceStorage{Device: 5, Inode: 11, ServerUUID: uuid},
	}
	shutdown := disabled
	shutdown.Action, shutdown.RestartDisabled = change.MySQLFenceRequestShutdown, true
	shutdown.EngineLogPrefix = change.MySQLFenceLogPrefix{Size: 130, SHA256: sha256.Sum256([]byte("exact engine log"))}
	if !disabled.Valid() || !shutdown.Valid() {
		t.Fatal("original MySQL actions failed validation")
	}
	prepare := func(request change.MySQLFenceActionRequest) (PreparedMySQLFenceAction, error) {
		return repository.prepareMySQLFenceAction(ctx, ref, store.revision, request)
	}
	if _, err := prepare(shutdown); err == nil {
		t.Fatal("shutdown bypassed durable restart exclusion")
	}
	first, err := prepare(disabled)
	if err != nil || len(first.Change.Mutations) != 1 || first.ReplayRevision != 0 {
		t.Fatalf("restart exclusion was not recorded exactly once: %v", err)
	}
	disabledRevision := store.commit(t, first.Change)
	disableKey := mysqlFenceActionKey(ref.WorkID, change.MySQLFenceDisableRestart)
	foreign := shutdown
	foreign.Storage.ServerUUID = "22222222-2222-3333-4444-555555555555"
	if _, err := prepare(foreign); err == nil {
		t.Fatal("shutdown accepted a substituted original server UUID")
	}
	operation, err := prepare(shutdown)
	if err != nil ||
		!slices.Contains(
			operation.Change.Conditions,
			keyvalue.Condition{Key: disableKey, ModRevision: disabledRevision},
		) {
		t.Fatalf("shutdown lacked exact compare for earlier exclusion: %v", err)
	}
	shutdownRevision := store.commit(t, operation.Change)
	replay, err := prepare(shutdown)
	if err != nil || len(replay.Change.Mutations) != 0 || replay.ReplayRevision != shutdownRevision {
		t.Fatalf("interrupted shutdown did not require readback: %v", err)
	}
	foreign = shutdown
	foreign.EngineLogPrefix.SHA256[0] ^= 0xff
	if _, err := prepare(foreign); err == nil {
		t.Fatal("shutdown replay rewrote the frozen engine log prefix")
	}
}

func TestMySQLFenceProofRequiresFreshCleanShutdownOfExactPredecessor(t *testing.T) {
	granted := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	target := mySQLFenceTestTarget(granted)
	prior := executionplan.BackingInstancePriorProof{Runtime: &change.DirectPredecessor{Target: target}}
	candidate := executionplan.DormantBackingCandidate{ContainerID: strings.Repeat("b", 64),
		DataVolumeID: ids.New(ids.KindVolume), DataDevice: 5, DataInode: 21}
	present := change.MySQLFencePresent{ContainerID: target.ContainerID, Status: "exited", RestartDisabled: true,
		StartedAt: target.StartedAt, FinishedAt: granted.Add(time.Second),
		Storage: change.MySQLFenceStorage{
			Device:     5,
			Inode:      11,
			ServerUUID: "11111111-2222-3333-4444-555555555555",
		},
		EngineLogPrefix:      change.MySQLFenceLogPrefix{Size: 130, SHA256: sha256.Sum256([]byte("old log"))},
		EngineShutdownSHA256: sha256.Sum256([]byte("shutdown complete"))}
	request := MySQLFenceReceiptRequest{GrantRevision: 10, ObservedAt: granted.Add(2 * time.Second), Present: &present}
	actions := mysqlFenceActionSet{disabledRevision: 11, shutdownRevision: 12, shutdown: change.MySQLFenceActionRequest{
		GrantRevision: request.GrantRevision, Action: change.MySQLFenceRequestShutdown, Target: target, RestartDisabled: true,
		Storage: present.Storage, EngineLogPrefix: present.EngineLogPrefix}}
	if err := validateMySQLFenceObservation(request, prior, candidate, actions, granted, nil); err != nil {
		t.Fatal(err)
	}
	for _, trial := range []struct {
		name string
		edit func(*change.MySQLFencePresent)
	}{
		{"restart enabled", func(proof *change.MySQLFencePresent) { proof.RestartDisabled = false }},
		{"force killed", func(proof *change.MySQLFencePresent) { proof.ExitCode = 137 }},
		{"clean shutdown marker missing", func(proof *change.MySQLFencePresent) { clear(proof.EngineShutdownSHA256[:]) }},
		{"foreign log", func(proof *change.MySQLFencePresent) { proof.EngineLogPrefix.SHA256[0] ^= 0xff }},
		{"wrong boot generation", func(proof *change.MySQLFencePresent) { proof.StartedAt = granted }},
		{"stale shutdown", func(proof *change.MySQLFencePresent) { proof.FinishedAt = granted.Add(-time.Second) }},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed, proof := request, present
			trial.edit(&proof)
			changed.Present = &proof
			if err := validateMySQLFenceObservation(changed, prior, candidate, actions, granted, nil); err == nil {
				t.Fatal("invalid predecessor became eligible for MySQL cutover")
			}
		})
	}
	candidate.DataInode = present.Storage.Inode
	if err := validateMySQLFenceObservation(request, prior, candidate, actions, granted, nil); err == nil {
		t.Fatal("same underlying directory crossed the MySQL predecessor fence")
	}
}

func TestMySQLFenceAbsenceCannotSkipReviewedNetworkAndDormantVolume(t *testing.T) {
	candidate := executionplan.DormantBackingCandidate{
		ContainerID:  strings.Repeat("b", 64),
		DataVolumeID: ids.New(ids.KindVolume),
	}
	sealed := change.DirectPredecessorAbsence{
		ProjectID:     ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID: ids.New(
			ids.KindService,
		),
		ConsumerNetworkID: ids.New(ids.KindNetwork),
		ConsumerDockerID:  strings.Repeat("a", 64),
	}
	prior := executionplan.BackingInstancePriorProof{Absence: &sealed}
	census := change.MySQLFenceAbsence{ProjectID: sealed.ProjectID, EnvironmentID: sealed.EnvironmentID,
		ServiceID: sealed.ServiceID, ConsumerNetworkID: sealed.ConsumerNetworkID, ConsumerDockerID: sealed.ConsumerDockerID,
		DormantCandidateID: candidate.ContainerID, ObservedVolumeIDs: []string{candidate.DataVolumeID}}
	request := MySQLFenceReceiptRequest{GrantRevision: 8, Absence: &census}
	if err := validateMySQLFenceObservation(request, prior, candidate, mysqlFenceActionSet{}, time.Time{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := validateMySQLFenceObservation(request, prior, candidate, mysqlFenceActionSet{disabledRevision: 9}, time.Time{}, nil); err == nil {
		t.Fatal("absence proof accepted stray predecessor mutation")
	}
	census.ConsumerDockerID = ""
	if err := validateMySQLFenceObservation(request, prior, candidate, mysqlFenceActionSet{}, time.Time{}, nil); err == nil {
		t.Fatal("absence proof accepted an unobserved configured network")
	}
	census.ConsumerDockerID = sealed.ConsumerDockerID
	census.ObservedVolumeIDs = nil
	if err := validateMySQLFenceObservation(request, prior, candidate, mysqlFenceActionSet{}, time.Time{}, nil); err == nil {
		t.Fatal("absence proof accepted an unobserved dormant volume")
	}
}

func TestMySQLConnectedAbsenceRetainsExactReviewedCensus(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixtureWithPublication(t,
		func(_ time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			plan.Mode, plan.EndpointEpoch, plan.Maintenance = change.Direct, 0, true
			return nil
		})
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	plan, attempt := loaded.state.Plan, loaded.view.Attempt.Attempt
	candidate := mySQLFinalDataRequestFixture(plan).Observation.Candidate
	generation, err := candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	verify, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verifyRevision := store.commit(t, verify.Change)
	verified := change.Receipt{Effect: verify.Effect, Observed: generation, Proof: testInput("b")}
	first, err := repository.PrepareReceipt(
		ctx,
		ref,
		store.revision,
		Report{Receipt: verified, GrantRevision: verifyRevision},
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, first.Change)
	fenceGrant, err := repository.PrepareGrant(ctx, ref, store.revision, 2, now)
	if err != nil {
		t.Fatal(err)
	}
	fenceGrantRevision := store.commit(t, fenceGrant.Change)
	sealed := change.DirectPredecessorAbsence{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment,
		ServiceID: plan.Service, ConsumerNetworkID: ids.New(ids.KindNetwork), ConsumerDockerID: strings.Repeat("a", 64),
		PriorRuntime: &change.AbsentRuntimeLineage{ContainerID: strings.Repeat("b", 64)}}
	reviewed := []string{ids.New(ids.KindAttach), ids.New(ids.KindAttach)}
	slices.Sort(reviewed)
	physical := strings.Repeat("c", 64)
	proof := change.MySQLFenceAbsence{ProjectID: sealed.ProjectID, EnvironmentID: sealed.EnvironmentID,
		ServiceID: sealed.ServiceID, ConsumerNetworkID: sealed.ConsumerNetworkID, ConsumerDockerID: sealed.ConsumerDockerID,
		PriorContainerID: sealed.PriorRuntime.ContainerID, DormantCandidateID: candidate.ContainerID, CheckedAttachIDs: slices.Clone(reviewed),
		CheckedConsumerIDs: []string{physical}, ObservedVolumeIDs: []string{candidate.DataVolumeID}}
	for name, edit := range map[string]func(*change.MySQLFenceAbsence){
		"missing Attach":    func(proof *change.MySQLFenceAbsence) { proof.CheckedAttachIDs = proof.CheckedAttachIDs[:1] },
		"foreign Attach":    func(proof *change.MySQLFenceAbsence) { proof.CheckedAttachIDs[1] = ids.New(ids.KindAttach) },
		"prior container":   func(proof *change.MySQLFenceAbsence) { proof.CheckedConsumerIDs = []string{proof.PriorContainerID} },
		"dormant candidate": func(proof *change.MySQLFenceAbsence) { proof.CheckedConsumerIDs = []string{proof.DormantCandidateID} },
		"duplicate runtime": func(proof *change.MySQLFenceAbsence) { proof.CheckedConsumerIDs = []string{physical, physical} },
		"foreign network":   func(proof *change.MySQLFenceAbsence) { proof.ConsumerDockerID = strings.Repeat("e", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			altered := proof
			altered.CheckedAttachIDs = slices.Clone(proof.CheckedAttachIDs)
			edit(&altered)
			if err := validateMySQLFenceAbsence(&altered, &sealed, candidate, reviewed); err == nil {
				t.Fatal("foreign observations satisfied the reviewed absence census")
			}
		})
	}
	if err := validateMySQLFenceAbsence(&proof, &sealed, candidate, reviewed); err != nil {
		t.Fatal(err)
	}
	observation := now.Add(time.Second)
	stored := storedMySQLFenceReceipt{Attempt: ref, GrantedAt: now,
		Request: MySQLFenceReceiptRequest{GrantRevision: fenceGrantRevision, ObservedAt: observation, Absence: &proof}}
	raw, err := encode(mysqlFenceReceiptKind, stored)
	if err != nil {
		t.Fatal(err)
	}
	fence := change.Receipt{
		Effect:   fenceGrant.Effect,
		Observed: fenceGrant.Effect.Target,
		Proof:    evidence(raw, fenceGrant.Effect.Plan),
	}
	confirmed, err := repository.PrepareReceipt(
		ctx,
		ref,
		store.revision,
		Report{Receipt: fence, GrantRevision: fenceGrantRevision},
		observation,
	)
	if err != nil {
		t.Fatal(err)
	}
	witnessKey := mysqlFenceReceiptKey(ref.WorkID)
	confirmed.Change.Mutations = append(
		confirmed.Change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: witnessKey, Value: raw},
	)
	fenceRevision := store.commit(t, confirmed.Change)
	saved, recorded, guards, err := readMySQLCommittedReceipt[storedMySQLFenceReceipt](
		ctx,
		repository,
		ref,
		fenceRevision,
		fence,
		witnessKey,
		mysqlFenceReceiptKind,
	)
	if err != nil || recorded != fenceRevision {
		t.Fatalf("the co-committed fence proof could not be reopened: %v", err)
	}
	report, _, err := reopenMySQLFinalDataFence(ref, attempt, fence, saved, recorded, attempt.Deadline.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := executionplan.DecodeMySQLFenceReport(report)
	if err != nil || reopened.Absence == nil || !slices.Equal(reopened.Absence.CheckedAttachIDs, reviewed) ||
		!slices.Equal(reopened.Absence.CheckedConsumerIDs, []string{physical}) {
		t.Fatalf("reconnect lost exact recorded consumer census: %v", err)
	}
	t.Run("replacement records an observation after the original deadline", func(t *testing.T) {
		replacement := attempt.Executor
		replacement.Generation++
		admission := attempt.Deadline.Add(time.Minute)
		observedAt := admission.Add(time.Second)
		scope := &agentpb.BackingChangeMySQLFenceReadbackScope{
			Original: report.GetScope(), ForwardStartedAtUnixNano: attempt.StartedAt.UnixNano(),
			OriginalGrantedAtUnixNano: now.UnixNano(), ReplacementHostId: replacement.HostID,
			ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
			LeaseRevision: fenceRevision + 1, AdmittedAtUnixNano: admission.UnixNano(),
			ExpiresAtUnixNano: admission.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
		}
		recovered, err := executionplan.EncodeMySQLFenceReadbackReport(scope, executionplan.MySQLFenceObservation{
			ObservedAt: observedAt, Absence: &proof,
		})
		if err != nil {
			t.Fatal(err)
		}
		retained := stored
		retained.Request.ObservedAt = observedAt
		receiptRevision := scope.LeaseRevision + 1
		if _, _, err := reopenMySQLFinalDataFence(ref, attempt, fence, retained, receiptRevision, observedAt); err == nil {
			t.Fatal("late observation opened without replacement authority")
		}
		wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(recovered.GetObserved())
		if err != nil {
			t.Fatal(err)
		}
		retained.Recovery = base64.RawStdEncoding.EncodeToString(wire)
		reopened, ack, err := reopenMySQLFinalDataFence(ref, attempt, fence, retained, receiptRevision, observedAt)
		if err != nil || !proto.Equal(recovered.GetObserved(), reopened) {
			t.Fatalf("failed to reopen the exact recovered report: %v", err)
		}
		if err := executionplan.ValidateMySQLFenceReadbackAck(&agentpb.BackingChangeMySQLFenceReadbackAck{
			Accepted: recovered, Receipt: ack,
		}, recovered, replacement); err != nil {
			t.Fatal(err)
		}
		retained.Request.ObservedAt = observedAt.Add(-time.Millisecond)
		if _, _, err := reopenMySQLFinalDataFence(ref, attempt, fence, retained, receiptRevision, observedAt); err == nil {
			t.Fatal("a different observation time reopened the recovered fence")
		}
	})
	store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: witnessKey, Value: raw}}},
	)
	if err := repository.ConfirmGrantReplay(ctx, guards); err == nil {
		t.Fatal("a rewritten census left its cached reconnect proof valid")
	}
}

func mySQLFenceTestTarget(at time.Time) change.FenceTarget {
	return change.FenceTarget{
		Engine:      change.MySQL,
		ContainerID: strings.Repeat("a", 64),
		ImageID:     "sha256:" + strings.Repeat("c", 64),
		StartedAt: at.Add(
			-time.Hour,
		),
		ProjectID:        ids.New(ids.KindProject),
		EnvironmentID:    ids.New(ids.KindEnvironment),
		ServiceID:        ids.New(ids.KindService),
		ComposeName:      "mysql",
		AppliedPlanID:    ids.New(ids.KindPlan),
		RenderGeneration: 3,
		DataVolumeID:     ids.New(ids.KindVolume),
		DataVolumeKey:    "db-old",
		RestartPolicy:    change.RestartPolicy{Name: "always"},
	}
}
