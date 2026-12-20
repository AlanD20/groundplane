package agent

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeBackingChangePostgresFenceBindsActionAndReceipt(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	proof := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)}
	target := backingfence.Target{
		Engine: backingchange.Postgres, ContainerID: strings.Repeat("a", 64), ImageID: "sha256:" + strings.Repeat("b", 64),
		StartedAt: assigned.Add(
			-time.Hour,
		), ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID: ids.New(
			ids.KindService,
		), ComposeName: "database", AppliedPlanID: ids.New(ids.KindPlan), RenderGeneration: 1,
		DataVolumeID: ids.New(
			ids.KindVolume,
		), DataVolumeKey: "data", RestartPolicy: backingchange.RestartPolicy{Name: "always"},
	}
	binding := backupruntime.PostgresInstanceFenceBinding{
		Attempt: attempt, GrantRevision: 18,
		Effect: backingchange.Effect{Plan: attempt.Input, Step: backingchange.FenceOriginal, Sequence: 2, After: proof,
			Target: backingchange.RuntimeGeneration{Runtime: proof, VolumeID: target.DataVolumeID}},
		Candidate: backingchange.Receipt{
			Effect: backingchange.Effect{Plan: attempt.Input, Step: backingchange.VerifyCandidate, Sequence: 1},
			Proof:  proof,
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request := func() *agentpb.AgentMessage {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing
		case <-ctx.Done():
			t.Fatal("request did not reach native stream")
			return nil
		}
	}
	actionResult := make(chan struct {
		replay bool
		err    error
	}, 1)
	go func() {
		replay, err := exchange.AdmitBackingChangePostgresFenceAction(ctx, backupruntime.PostgresInstanceFenceMutation{
			Binding: binding, Action: backingfence.RequestShutdown, Target: target, Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 500},
		})
		actionResult <- struct {
			replay bool
			err    error
		}{replay, err}
	}()
	action := request().GetBackingChangePostgresFenceActionRequest()
	if !proto.Equal(action.GetAttempt(), start.GetAttempt()) || action.GetGrantRevision() != binding.GrantRevision ||
		action.GetAction() != agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN ||
		!action.GetRestartDisabled() || action.GetContainerId() != target.ContainerID || action.GetStartedAtUnixNano() != target.StartedAt.UnixNano() {
		t.Fatalf("outbound fence mutated exact precondition: %v", action)
	}
	actionAck := &agentpb.BackingChangePostgresFenceActionAck{
		Admitted:       action,
		ActionRevision: binding.GrantRevision + 1,
		Replay:         true,
	}
	sendAction := func(ack *agentpb.BackingChangePostgresFenceActionAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresFenceActionAck{
				BackingChangePostgresFenceActionAck: ack,
			}},
		)
	}
	wrongAction := proto.CloneOf(actionAck)
	wrongAction.Admitted.RestartDisabled = false
	if handled, err := sendAction(wrongAction); !handled || err == nil {
		t.Fatalf("accepted substituted action: %t, %v", handled, err)
	}
	if handled, err := sendAction(actionAck); !handled || err != nil {
		t.Fatalf("exact replay was refused: %t, %v", handled, err)
	}
	select {
	case ack := <-actionResult:
		if ack.err != nil || !ack.replay {
			t.Fatalf("lost replay state: %+v", ack)
		}
	case <-ctx.Done():
		t.Fatal("action did not return admitted replay")
	}

	observed := backupruntime.PostgresInstanceFenceObservation{Binding: binding, ObservedAt: time.Now().UTC(),
		Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 500},
		Original: &backingfence.Observation{
			ContainerID:     target.ContainerID,
			Status:          backingfence.Exited,
			RestartDisabled: true,
			StartedAt:       target.StartedAt,
			FinishedAt:      assigned.Add(time.Millisecond),
		}}
	type receiptResult struct {
		proof    workexecution.Input
		revision int64
		err      error
	}
	received := make(chan receiptResult, 1)
	go func() {
		proof, revision, err := exchange.ReportBackingChangePostgresFence(ctx, observed)
		received <- receiptResult{proof, revision, err}
	}()
	report := request().GetBackingChangePostgresFenceReport()
	if original := report.GetOriginal(); original == nil || original.ExitCode == nil || original.GetExitCode() != 0 ||
		report.GetAbsence() != nil {
		t.Fatalf("clean exit was not explicit in outbound report: %v", report)
	}
	if handled, err := sendAction(actionAck); !handled || err == nil {
		t.Fatalf("late action ACK satisfied report waiter: %t, %v", handled, err)
	}
	receipt := &agentpb.BackingChangePostgresFenceReceiptAck{
		Accepted:        report,
		ReceiptRevision: binding.GrantRevision + 2,
		ProofId:         proof.ID,
		ProofSha256:     proof.SHA256,
	}
	sendReceipt := func(ack *agentpb.BackingChangePostgresFenceReceiptAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresFenceReceiptAck{
				BackingChangePostgresFenceReceiptAck: ack,
			}},
		)
	}
	withoutExit := proto.CloneOf(receipt)
	withoutExit.Accepted.GetOriginal().ExitCode = nil
	withoutProof := proto.CloneOf(receipt)
	withoutProof.ProofId = ""
	for _, invalid := range []*agentpb.BackingChangePostgresFenceReceiptAck{withoutExit, withoutProof} {
		if handled, err := sendReceipt(invalid); !handled || err == nil {
			t.Fatalf("inexact report or invalid proof satisfied receipt waiter: %t, %v", handled, err)
		}
	}
	if handled, err := sendReceipt(receipt); !handled || err != nil {
		t.Fatalf("exact committed receipt was refused: %t, %v", handled, err)
	}
	select {
	case got := <-received:
		if got.err != nil || got.revision != receipt.GetReceiptRevision() || got.proof != proof {
			t.Fatalf("lost committed receipt: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("fence did not return committed receipt")
	}

	observed.Binding.Effect.Target = backingchange.RuntimeGeneration{}
	observed.Absence = &backingfence.AbsenceReceipt{ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID,
		ServiceID: target.ServiceID, ConsumerNetworkID: ids.New(ids.KindNetwork), DormantCandidateID: strings.Repeat("c", 64),
		CheckedConsumerIDs: []string{strings.Repeat("d", 64)}, ObservedVolumeIDs: []string{ids.New(ids.KindVolume)}}
	if _, err := encodeNativePostgresFenceReport(ctx, observed); err == nil {
		t.Fatal("accepted both clean exit and absence in a single fence report")
	}
	observed.Original = nil
	if _, err := encodeNativePostgresFenceReport(ctx, observed); err == nil {
		t.Fatal("absence report accepted the prior runtime's storage observation")
	}
	observed.Storage = backingchange.PostgresStorageIdentity{}
	absence, err := encodeNativePostgresFenceReport(ctx, observed)
	if err != nil || absence.GetOriginal() != nil ||
		absence.GetAbsence().GetDormantCandidateId() != observed.Absence.DormantCandidateID ||
		!slices.Equal(absence.GetAbsence().GetCheckedConsumerIds(), observed.Absence.CheckedConsumerIDs) ||
		!slices.Equal(absence.GetAbsence().GetObservedVolumeIds(), observed.Absence.ObservedVolumeIDs) {
		t.Fatalf("missing-primary report lost exact census: %v, %v", absence, err)
	}
}
