package etcd

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresInterruptedOriginalRecovery(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	candidate executionplan.DormantBackingCandidate,
	fencedRevision, finalRevision, enableRevision, dispatchRevision int64,
	at time.Time,
	commit func(...workqueue.Change) int64,
) {
	t.Helper()
	ctx := t.Context()
	if _, err := ledger.ReadInterruptedPostgresOriginalRecovery(ctx, ref, dispatchRevision, ref.Executor); err == nil {
		t.Fatal("original running executor acquired replacement recovery authority")
	}
	target := workexecution.Placement{Executor: workexecution.Agent, HostID: ref.Executor.HostID}
	executor, err := queue.ReadExecutor(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	next := executor.Record
	next.Identity.Generation = 0
	next.ProcessGeneration[0]++
	registration, registered, err := workqueue.PrepareRegistration(executor, next)
	if err != nil {
		t.Fatal(err)
	}
	replacement := registered.Identity
	revision := commit(registration)
	revision = verifyConsumedPostgresStartAgentUpdate(
		t,
		ledger,
		queue,
		ref,
		replacement,
		dispatchRevision,
		revision,
		commit,
	)
	scoped, err := ledger.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil || scoped.Candidate != candidate || scoped.FenceRevision != fencedRevision ||
		scoped.FinalDataRevision != finalRevision ||
		scoped.EnableGrantRevision != enableRevision ||
		scoped.StartDispatchRevision != dispatchRevision ||
		!scoped.FencedOriginal.Storage.Valid() ||
		scoped.Original.Target.ContainerID != scoped.FencedOriginal.ContainerID ||
		scoped.Original.Target.ContainerID == candidate.ContainerID {
		t.Fatalf("interrupted original recovery lost consumed start or exact stopped scope: %v", err)
	}
	defer clear(scoped.Inputs.Artifact)
	defer clear(scoped.Inputs.Runtime)
	defer clear(scoped.Inputs.PriorRuntime)
	defer clear(scoped.Inputs.PriorAbsence)
	observation := changeledger.InterruptedPostgresOriginalRecoveryObservation{
		FenceRevision: fencedRevision, FinalDataRevision: finalRevision, EnableGrantRevision: enableRevision, StartDispatchRevision: dispatchRevision,
		DispatchAdmittedAt: scoped.DispatchAdmittedAt,
		Original:           scoped.FencedOriginal, Candidate: candidate, CandidateNeverStarted: true,
		CandidateRestartPolicy: "unless-stopped", CandidateEndpointAbsent: true, ObservedAt: at,
	}
	wrong := observation
	wrong.CandidateNeverStarted = false
	if _, err := ledger.PrepareInterruptedPostgresOriginalRecoveryInspection(ctx, ref, revision, replacement, wrong, at); err == nil {
		t.Fatal("candidate inspection accepted possible writable start history")
	}
	wrong = observation
	wrong.Original.Storage.Inode++
	if _, err := ledger.PrepareInterruptedPostgresOriginalRecoveryInspection(ctx, ref, revision, replacement, wrong, at); err == nil {
		t.Fatal("original recovery accepted a different retained data inode")
	}
	if _, err := ledger.PrepareInterruptedPostgresOriginalRecoveryInspection(ctx, ref, revision, replacement, observation, at.Add(time.Minute)); err == nil {
		t.Fatal("stale physical observation acquired fresh recovery authority")
	}
	prepared, err := ledger.PrepareInterruptedPostgresOriginalRecoveryInspection(
		ctx,
		ref,
		revision,
		replacement,
		observation,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	enabled := changeledger.ReceiptKey(ref.WorkID, 4)
	raced := commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: enabled}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: enabled, Value: []byte("competing running candidate receipt")},
		}})
	if result, err := queue.Commit(ctx, prepared.Change); err != nil || result.Succeeded {
		t.Fatalf("recovery observation raced across candidate running evidence: %+v, %v", result, err)
	}
	if _, err := ledger.ReadInterruptedPostgresOriginalRecovery(ctx, ref, raced, replacement); err == nil {
		t.Fatal("scope admitted after a candidate enabled receipt appeared")
	}
	commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: enabled, ModRevision: raced}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: enabled}}})
	saved := commit(prepared.Change)
	replay, err := ledger.PrepareInterruptedPostgresOriginalRecoveryInspection(
		ctx,
		ref,
		saved,
		replacement,
		observation,
		at.Add(time.Minute),
	)
	if err != nil || replay.ReplayRevision != saved || len(replay.Change.Mutations) != 0 {
		t.Fatalf("exact previously recorded inspection could not replay: %v", err)
	}
	retired := verifyPostgresInterruptedCandidateRetirement(
		t,
		ledger,
		queue,
		ref,
		replacement,
		observation,
		saved,
		at,
		commit,
	)
	scope, err := ledger.Read(ctx, ref, retired)
	if err != nil || scope.Cutover.Pending == nil || scope.Cutover.Pending.Step != change.EnableCandidate ||
		len(scope.Cutover.Receipts) != 3 || scope.Revision != enableRevision {
		t.Fatalf("recovery inspection modified or settled forward state: %v", err)
	}
}

func verifyPostgresInterruptedCandidateRetirement(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	replacement workexecution.Identity,
	inspected changeledger.InterruptedPostgresOriginalRecoveryObservation,
	saved int64,
	at time.Time,
	commit func(...workqueue.Change) int64,
) int64 {
	t.Helper()
	ctx := t.Context()
	if _, err := ledger.PrepareInterruptedPostgresOriginalRecoveryRetirement(ctx, ref, saved, replacement, saved,
		at.Add(time.Minute)); err == nil {
		t.Fatal("stale physical inspection authorized fresh candidate removal")
	}
	first, err := ledger.PrepareInterruptedPostgresOriginalRecoveryRetirement(
		ctx,
		ref,
		saved,
		replacement,
		saved,
		at.Add(time.Second),
	)
	if err != nil || len(first.Change.Mutations) != 1 || first.ReplayRevision != 0 ||
		first.InspectionRevision != saved ||
		first.GrantedTo != replacement {
		t.Fatalf("fresh physical inspection did not authorize exact controlled retirement: %v", err)
	}
	granted := commit(first.Change)
	replayed, err := ledger.PrepareInterruptedPostgresOriginalRecoveryRetirement(
		ctx,
		ref,
		granted,
		replacement,
		saved,
		at.Add(time.Minute),
	)
	if err != nil || replayed.ReplayRevision != granted || len(replayed.Change.Mutations) != 0 {
		t.Fatalf("exact retirement grant did not reopen read-only: %v", err)
	}
	target := workexecution.Placement{Executor: workexecution.Agent, HostID: ref.Executor.HostID}
	executor, err := queue.ReadExecutor(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	next := executor.Record
	next.Identity.Generation = 0
	next.ProcessGeneration[0]++
	registration, registered, err := workqueue.PrepareRegistration(executor, next)
	if err != nil {
		t.Fatal(err)
	}
	latest := commit(registration)
	if err := ledger.ConfirmGrantReplay(ctx, replayed.Change.Conditions); err == nil {
		t.Fatal("old replacement retained authority under new process registration")
	}
	readonly, err := ledger.ReadInterruptedPostgresOriginalRecoveryRetirement(ctx, ref, latest, registered.Identity)
	if err != nil || readonly.ReplayRevision != granted || readonly.GrantedTo != replacement ||
		len(readonly.Change.Mutations) != 0 {
		t.Fatalf("later replacement lost read-only access to exact existing retirement authority: %v", err)
	}
	candidate := inspected.Candidate
	proof := changeledger.InterruptedPostgresOriginalCandidateRetired{Original: inspected.Original,
		Candidate: executionplan.DormantPostgresRetirementReadback{
			ForwardAttemptID: ref.AttemptID,
			VerifiedRevision: saved,
			CleanupRevision:  granted,
			ContainerID:      candidate.ContainerID,
			VolumeID:         candidate.DataVolumeID,
			DockerName:       candidate.DataDockerName,
			Device:           candidate.DataDevice,
			Inode:            candidate.DataInode,
			ObservedAt:       at.Add(3 * time.Second),
		},
	}
	wrong := proof
	wrong.Candidate.Inode++
	if _, err := ledger.PrepareInterruptedPostgresOriginalRecoveryRetired(ctx, ref, latest, registered.Identity, wrong,
		at.Add(4*time.Second)); err == nil {
		t.Fatal("candidate retirement accepted absence of a foreign inode")
	}
	if _, err := ledger.PrepareInterruptedPostgresOriginalRecoveryRetired(ctx, ref, latest, replacement, proof,
		at.Add(4*time.Second)); err == nil {
		t.Fatal("displaced replacement recorded physical exclusion")
	}
	result, err := ledger.PrepareInterruptedPostgresOriginalRecoveryRetired(
		ctx,
		ref,
		latest,
		registered.Identity,
		proof,
		at.Add(4*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	retired := commit(result.Change)
	ack, err := ledger.PrepareInterruptedPostgresOriginalRecoveryRetired(
		ctx,
		ref,
		retired,
		registered.Identity,
		proof,
		at.Add(time.Minute),
	)
	if err != nil || ack.ReplayRevision != retired || len(ack.Change.Mutations) != 0 {
		t.Fatalf("candidate retirement receipt could not replay: %v", err)
	}
	return verifyPostgresInterruptedOriginalRestart(
		t,
		ledger,
		queue,
		ref,
		registered.Identity,
		retired,
		inspected.Original,
		at.Add(5*time.Second),
		commit,
	)
}

func verifyPostgresInterruptedOriginalRestart(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	replacement workexecution.Identity,
	retired int64,
	fenced changeledger.PostgresFencePresent,
	at time.Time,
	commit func(...workqueue.Change) int64,
) int64 {
	t.Helper()
	ctx := t.Context()
	scope, err := ledger.ReadInterruptedPostgresOriginalRecovery(ctx, ref, retired, replacement)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(scope.Inputs.Artifact)
	defer clear(scope.Inputs.Runtime)
	defer clear(scope.Inputs.PriorRuntime)
	defer clear(scope.Inputs.PriorAbsence)
	start := changeledger.PostgresOriginalRestartRequest{RetiredRevision: retired, Original: fenced,
		OriginalArtifactSHA256: scope.Original.AppliedArtifactSHA256, CandidateAbsent: true, ObservedAt: at}
	bad := start
	bad.CandidateAbsent = false
	if _, err := ledger.PrepareInterruptedPostgresOriginalRestart(ctx, ref, retired, replacement, bad, at); err == nil {
		t.Fatal("original start admitted without candidate exclusion")
	}
	prepared, err := ledger.PrepareInterruptedPostgresOriginalRestart(ctx, ref, retired, replacement, start, at)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.ReplayRevision != 0 {
		t.Fatalf("durable original restart did not prepare: %v", err)
	}
	started := commit(prepared.Change)
	replayed, err := ledger.PrepareInterruptedPostgresOriginalRestart(
		ctx,
		ref,
		started,
		replacement,
		start,
		at.Add(time.Minute),
	)
	if err != nil || replayed.ReplayRevision != started || len(replayed.Change.Mutations) != 0 {
		t.Fatalf("original start grant replay changed its first authorization: %v", err)
	}
	network, err := networkname.New(scope.Original.ConsumerNetworkID)
	if err != nil {
		t.Fatal(err)
	}
	running := changeledger.PostgresOriginalRunningReport{RetiredRevision: retired, StartRevision: started,
		Original: executionplan.PostgresRollbackStartedRuntime{ContainerID: fenced.ContainerID,
			LocalImageID: scope.Original.Target.ImageID, ArtifactSHA256: start.OriginalArtifactSHA256,
			NetworkID: strings.Repeat("a", 64), EndpointID: strings.Repeat("b", 64), Address: "10.0.4.3",
			StartedAt: at.Add(time.Second), Storage: fenced.Storage},
		StableAlias: backingendpoint.New(scope.Plan.Service), NetworkName: network, ServerVersion: "16.13",
		PostmasterStartedAt: at.Add(
			2 * time.Second,
		), ObservedAt: at.Add(3 * time.Second), CandidateAbsent: true, Primary: true, RestartDisabled: true}
	foreign := running
	foreign.Original.StartedAt = prepared.ExpiresAt.Add(time.Nanosecond)
	if _, err := ledger.PrepareInterruptedPostgresOriginalRunning(ctx, ref, started, replacement, foreign, at.Add(4*time.Second)); err == nil {
		t.Fatal("original serving proof accepted a boot outside the issued Start window")
	}
	verified, err := ledger.PrepareInterruptedPostgresOriginalRunning(
		ctx,
		ref,
		started,
		replacement,
		running,
		at.Add(4*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	serving := commit(verified.Change)
	request := changeledger.PostgresOriginalRecoveryPolicyRequest{RunningRevision: serving,
		Original: running.Original, CandidateAbsent: true, ObservedAt: at.Add(5 * time.Second)}
	policy, err := ledger.PrepareInterruptedPostgresOriginalRecoveryPolicy(
		ctx,
		ref,
		serving,
		replacement,
		request,
		request.ObservedAt,
	)
	if err != nil || policy.Policy != scope.Original.Target.RestartPolicy {
		t.Fatalf("could not restore exact reviewed policy: %v", err)
	}
	action := commit(policy.Change)
	request.ObservedAt = at.Add(6 * time.Second)
	report := changeledger.PostgresOriginalRecoveryPolicyReport{PostgresOriginalRecoveryPolicyRequest: request,
		ActionRevision: action, Policy: policy.Policy}
	verifiedPolicy, err := ledger.PrepareInterruptedPostgresOriginalRecoveryPolicyReport(
		ctx,
		ref,
		action,
		replacement,
		report,
		request.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.PrepareInterruptedPostgresOriginalRestoral(ctx, ref, action, replacement, serving, at.Add(7*time.Second)); err == nil {
		t.Fatal("original runtime published before receiving its approved policy readback")
	}
	policyRead := commit(verifiedPolicy.Change)
	delivery, err := ledger.ReadInterruptedPostgresOriginalRecoveryPolicy(ctx, ref, policyRead, replacement)
	if err != nil || delivery.IssuedPolicy == nil || delivery.IssuedPolicy.Revision != action ||
		delivery.PolicyReceiptRevision != policyRead || delivery.Running != running || len(delivery.OriginalArtifact) == 0 {
		t.Fatalf("reconnect lost exact restart artifact, serving fact or policy: %v", err)
	}
	defer clear(delivery.OriginalArtifact)
	defer clear(delivery.Inputs.Artifact)
	defer clear(delivery.Inputs.Runtime)
	defer clear(delivery.Inputs.PriorRuntime)
	defer clear(delivery.Inputs.PriorAbsence)
	publication, err := ledger.PrepareInterruptedPostgresOriginalRestoral(
		ctx,
		ref,
		policyRead,
		replacement,
		serving,
		at.Add(8*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(publication.Change.Mutations)
	runtimeKey := backingpostgresruntime.Key(scope.Plan.Environment, scope.Plan.Service)
	var adopted bool
	for _, mutation := range publication.Change.Mutations {
		if mutation.Key != runtimeKey {
			continue
		}
		current, err := backingpostgresruntime.Decode(mutation.Value)
		if err != nil || current.Restoral == nil || current.Restoral.Original != running.Original ||
			current.Provisioning == nil || current.Restoral.Attempt.Outcome != workexecution.Failed {
			t.Fatalf("runtime restoral did not preserve applied authority and publish the new original boot: %v", err)
		}
		adopted = true
		clear(current.Artifact)
	}
	if !adopted {
		t.Fatal("terminal transaction did not publish the current PostgreSQL runtime")
	}
	published := commit(publication.Change)
	replay, err := ledger.PrepareInterruptedPostgresOriginalRestoral(
		ctx,
		ref,
		published,
		replacement,
		serving,
		at.Add(9*time.Second),
	)
	if err != nil || replay.ReplayRevision != published || len(replay.Change.Mutations) != 0 {
		t.Fatalf("restoral terminal settlement could not replay: %v", err)
	}
	finished, err := queue.ReadFinishedWork(ctx, ref.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := ledger.PrepareInstanceTaskFinish(ctx, finished)
	if err != nil {
		t.Fatal(err)
	}
	finish, err := queue.PrepareTaskFinish(ctx, finished.Task, at.Add(10*time.Second), at.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	commit(authority, finish)
	return published
}
