package agent

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLCandidateStartNativeAuthorityKeepsLookupAndDispatchSeparate(t *testing.T) {
	at := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, at)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &at
	intent := nativeMySQLStartIntentFixture(t, attempt)
	var dispatchRevision int64
	authority := trackMySQLStartAdmission(exchange.mySQLCandidateStartAuthority(), &dispatchRevision)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		admission *backingfence.MySQLCandidateStartAdmission
		first     bool
		err       error
	}
	replied := make(chan result, 1)
	go func() {
		record, err := authority.Lookup(ctx, intent)
		replied <- result{admission: record, err: err}
	}()
	send := func(ack *agentpb.BackingChangeMySQLCandidateStartAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlCandidateStartAck{
				BackingChangeMysqlCandidateStartAck: ack,
			}},
		)
	}
	read := func(action agentpb.BackingChangeMySQLCandidateStartAction) *agentpb.BackingChangeMySQLCandidateStartRequest {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			request := outgoing.GetBackingChangeMysqlCandidateStart()
			if request.GetAction() != action {
				t.Fatalf("unexpected start request action: %v", request.GetAction())
			}
			return request
		case <-ctx.Done():
			t.Fatal("MySQL native start request did not reach the Agent channel")
			return nil
		}
	}
	await := func() result {
		t.Helper()
		select {
		case got := <-replied:
			return got
		case <-ctx.Done():
			t.Fatal("MySQL native start response was not delivered")
			return result{}
		}
	}
	lookup := read(executionplan.MySQLCandidateStartLookup)
	absence, err := executionplan.EncodeMySQLCandidateStartAck(lookup, nil)
	if err != nil {
		t.Fatal(err)
	}
	if handled, err := send(absence); !handled || err != nil {
		t.Fatalf("exact absent lookup was rejected: %t %v", handled, err)
	}
	if got := await(); got.err != nil || got.admission != nil || dispatchRevision != 0 {
		t.Fatalf("lookup absence produced dispatch authority: %+v", got)
	}
	go func() {
		record, first, err := authority.Admit(ctx, intent)
		replied <- result{admission: &record, first: first, err: err}
	}()
	admit := read(executionplan.MySQLCandidateStartAdmit)
	if handled, err := send(absence); !handled || err == nil {
		t.Fatalf("late lookup acknowledgement satisfied the new admit waiter: %t %v", handled, err)
	}
	saved := executionplan.MySQLCandidateStartWireProof{Revision: 43, AdmittedAt: at, MayDispatch: false}
	ack, err := executionplan.EncodeMySQLCandidateStartAck(admit, &saved)
	if err != nil {
		t.Fatal(err)
	}
	if handled, err := send(ack); !handled || err != nil {
		t.Fatalf("exact replay acknowledgement was rejected: %t %v", handled, err)
	}
	got := await()
	if got.err != nil || got.admission == nil || got.admission.Revision != 43 || got.first || dispatchRevision != 43 {
		t.Fatalf("replayed start did not remain read-only: %+v", got)
	}
}

func TestMySQLCandidateStartReopensOnlyTheAssignedFinalDataTranscript(t *testing.T) {
	at := time.Now().UTC().Add(-time.Second)
	exchange, started := nativeStartClockFixture(t, at)
	attempt, err := workexecution.DecodeAgentAttempt(started.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &at
	intent := nativeMySQLStartIntentFixture(t, attempt)
	final := backingchange.Effect{Plan: attempt.Input, Step: backingchange.VerifyFinalData, Sequence: 3,
		After: nativeMySQLStartTestRef("1"), Target: intent.Grant.Target}
	scope, err := executionplan.EncodeMySQLFinalDataScope(attempt, final, 40)
	if err != nil {
		t.Fatal(err)
	}
	report, err := executionplan.EncodeMySQLFinalDataReport(scope, executionplan.MySQLFinalDataReport{
		ObservedAt: at, Artifact: nativeMySQLStartTestRef("2"), FenceProof: final.After, Observation: intent.Candidate,
	})
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{Effect: final, Observed: final.Target, Proof: intent.FinalDataProof}
	ack, err := executionplan.EncodeMySQLFinalDataAck(report, receipt, 41)
	if err != nil {
		t.Fatal(err)
	}
	assignment := &agentpb.BackingChangeAssignment{Attempt: started.GetAttempt(),
		VerifiedMysqlFinalData: &agentpb.BackingChangeMySQLCommittedFinalData{
			Delivery: &agentpb.BackingChangeMySQLFinalDataDelivery{Scope: scope}, Report: report, Ack: ack,
		}}
	got, err := reopenMySQLFinalDataFromAssignment(assignment, receipt)
	if err != nil || got.Receipt != receipt || got.Report != report || got.Ack != ack {
		t.Fatalf("the exact committed transcript was not reopened: %+v %v", got, err)
	}
	for _, edit := range []func(*agentpb.BackingChangeAssignment){
		func(value *agentpb.BackingChangeAssignment) { value.VerifiedMysqlFinalData = nil },
		func(value *agentpb.BackingChangeAssignment) { value.Attempt.AttemptId = ids.New(ids.KindAttempt) },
		func(value *agentpb.BackingChangeAssignment) {
			value.VerifiedMysqlFinalData.Delivery.Scope.GrantRevision++
		},
		func(value *agentpb.BackingChangeAssignment) { value.VerifiedMysqlFinalData.Report.Entries++ },
	} {
		changed := proto.CloneOf(assignment)
		edit(changed)
		if got, err := reopenMySQLFinalDataFromAssignment(changed, receipt); err == nil || got.Ack != nil {
			t.Fatal("foreign or incomplete final-data transcript was accepted")
		}
	}
}

func TestMySQLCandidateStartReaderRequiresTheExactCommittedPrefix(t *testing.T) {
	artifact, old := nativeMySQLStartTestRef("3"), nativeMySQLStartTestRef("4")
	plan := backingchange.Plan{
		ID:          ids.New(ids.KindPlan),
		Mode:        backingchange.Direct,
		Operation:   backingchange.RestoreInstance,
		Maintenance: true,
		BackingProject: ids.New(
			ids.KindProject,
		),
		Environment:     ids.New(ids.KindEnvironment),
		Service:         ids.New(ids.KindService),
		RecoveryPoint:   ids.New(ids.KindRecoveryPoint),
		RestoreArtifact: &artifact,
		PriorAbsence:    &old,
		CandidateInput: nativeMySQLStartTestRef(
			"5",
		),
		CandidateVolume: ids.New(ids.KindVolume),
		Consumers:       nativeMySQLStartTestRef("6"),
	}
	reference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	candidate := backingchange.RuntimeGeneration{Runtime: nativeMySQLStartTestRef("7"), VolumeID: plan.CandidateVolume}
	progress, err := plan.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	for sequence := 1; sequence <= 3; sequence++ {
		progress, err = progress.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		observed := candidate
		if sequence == 2 {
			observed = progress.Pending.Target
		}
		progress, err = progress.Acknowledge(plan, backingchange.Receipt{
			Effect: *progress.Pending, Proof: nativeMySQLStartTestRef("8"), Observed: observed,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	progress, err = progress.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	bound := executionplan.BoundBackingChange{Plan: plan, Cutover: progress, PendingGrantRevision: 40}
	final := progress.Receipts[2]
	prefix, err := mySQLStartFinalDataPrefix(bound, final)
	if err != nil || len(prefix.Cutover.Receipts) != 2 || prefix.Cutover.Pending != nil ||
		len(bound.Cutover.Receipts) != 3 ||
		bound.Cutover.Pending.Step != backingchange.EnableCandidate {
		t.Fatalf("cannot reopen the authenticated stage-three delivery: %v", err)
	}
	mismatch := final
	mismatch.Proof = nativeMySQLStartTestRef("9")
	if _, err := mySQLStartFinalDataPrefix(bound, mismatch); err == nil {
		t.Fatal("the latest assignment accepted unrelated committed final-data evidence")
	}
}

func TestMySQLCandidateStartReadbackUsesCommittedEndpoint(t *testing.T) {
	at := time.Now().UTC().Add(-time.Second)
	exchange, started := nativeStartClockFixture(t, at)
	attempt, err := workexecution.DecodeAgentAttempt(started.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &at
	intent := nativeMySQLStartIntentFixture(t, attempt)
	report := &agentpb.BackingChangeMySQLCandidateStartedReport{}
	receipt := backingchange.Receipt{
		Effect:   intent.Grant,
		Observed: intent.Grant.Target,
		Proof:    nativeMySQLStartTestRef("d"),
	}
	final := &executionplan.BoundMySQLStartedAssignment{Receipt: receipt, ReceiptRevision: 44,
		Observation: executionplan.MySQLCandidateStartedWireObservation{
			Intent: executionplan.MySQLCandidateStartWireIntent{
				Grant: intent.Grant, GrantRevision: intent.GrantRevision, Candidate: intent.Candidate, FinalDataProof: intent.FinalDataProof,
			},
			DispatchRevision: 43, StartedAt: at, Network: "owned-bridge", EndpointID: "original-endpoint", Address: "10.1.1.2",
		}}
	bound := executionplan.BoundBackingChange{Attempt: attempt, VerifiedMySQLStarted: final}
	assignment := &agentpb.BackingChangeAssignment{
		VerifiedMysqlStarted: &agentpb.BackingChangeMySQLCommittedStarted{Report: report},
	}
	loaded, err := reopenMySQLCandidateStartReadback(t.Context(), assignment, bound, attempt)
	if err != nil || loaded.Receipt != receipt || loaded.ReceiptRevision != 44 || loaded.DispatchRevision != 43 ||
		loaded.Observation.EndpointID != "original-endpoint" || loaded.Observation.StartedAt != at || loaded.Report != report {
		t.Fatalf("committed readback changed original runtime evidence: %+v %v", loaded, err)
	}
	foreign := attempt
	foreign.ID = ids.New(ids.KindAttempt)
	if got, err := reopenMySQLCandidateStartReadback(t.Context(), assignment, bound, foreign); err == nil ||
		got.ReceiptRevision != 0 {
		t.Fatal("foreign attempt could reuse the committed runtime")
	}
}

func nativeMySQLStartIntentFixture(t *testing.T, attempt workexecution.Attempt) backingfence.MySQLCandidateStartIntent {
	t.Helper()
	volume := ids.New(ids.KindVolume)
	dormant := executionplan.DormantBackingCandidate{
		Input: nativeMySQLStartTestRef("b"), ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("3", 64),
		LocalImageID: "sha256:" + strings.Repeat(
			"4",
			64,
		), ConfigSHA256: sha256.Sum256([]byte("exact prepared configuration")),
		DataVolumeID: volume, DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 5, DataInode: 11,
	}
	generation, err := dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	final := nativeMySQLStartTestRef("c")
	return backingfence.MySQLCandidateStartIntent{
		Attempt: attempt, GrantRevision: 42, FinalDataProof: final,
		Grant: backingchange.Effect{
			Plan:     attempt.Input,
			Step:     backingchange.EnableCandidate,
			Sequence: 4,
			Target:   generation,
			After:    final,
		},
		Candidate: executionplan.MySQLFinalDataObservation{
			Candidate: dormant, ConsumerDockerID: strings.Repeat("5", 64),
			Storage: backingchange.MySQLFenceStorage{
				Device:     5,
				Inode:      11,
				ServerUUID: "11111111-2222-3333-4444-555555555555",
			},
			CatalogSHA256: sha256.Sum256(
				[]byte("catalog"),
			), TreeSHA256: sha256.Sum256([]byte("physical candidate")), Bytes: 4096, Entries: 3,
		},
	}
}

func nativeMySQLStartTestRef(digit string) workexecution.Input {
	return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(digit, 64)}
}
