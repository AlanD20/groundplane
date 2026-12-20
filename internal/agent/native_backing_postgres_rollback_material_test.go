package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativePostgresRollbackInspectionMaterialScopesAndClearsOriginal(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reference := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	}
	previous, artifact := reference(), reference()
	forward := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Operation: backingchange.RestoreInstance, Mode: backingchange.Direct, Maintenance: true,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		), RestoreArtifact: &artifact, Consumers: reference(), CandidateInput: reference(),
		PriorRuntime: &previous, PriorVolume: ids.New(ids.KindVolume), CandidateVolume: ids.New(ids.KindVolume)}
	original, err := proto.Marshal(
		&agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig), OwnerId: forward.Environment},
	)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(original)
	prior := backingchange.DirectPredecessor{
		HostID:                exchange.identity.HostID,
		AppliedArtifactSHA256: hex.EncodeToString(digest[:]),
		Target: backingchange.FenceTarget{Engine: backingchange.Postgres, ProjectID: forward.BackingProject,
			EnvironmentID: forward.Environment, ServiceID: forward.Service, DataVolumeID: forward.PriorVolume},
	}
	type outcome struct {
		material PostgresRollbackInspectionMaterial
		err      error
	}
	returned := make(chan outcome, 1)
	const fenceRevision = 42
	go func() {
		material, err := exchange.RequestPostgresRollbackInspectionMaterial(
			ctx,
			attempt,
			forward,
			prior,
			fenceRevision,
			true,
		)
		returned <- outcome{material, err}
	}()
	var request *agentpb.BackingChangePostgresRollbackInspectionRequest
	select {
	case outgoing := <-exchange.outgoing:
		request = outgoing.GetBackingChangePostgresRollbackInspectionRequest()
	case <-ctx.Done():
		t.Fatal("inspection request did not reach the Agent stream")
	}
	if request.GetFenceRevision() != fenceRevision || !request.GetOriginalArtifact() ||
		request.GetAttempt().GetAttemptId() != attempt.ID {
		t.Fatalf("inspection request omitted its exact attempt, revision or data scope: %v", request)
	}
	deliver := func(delivery *agentpb.BackingChangePostgresRollbackInspectionDelivery, want bool) {
		t.Helper()
		if handled, err := exchange.accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresRollbackInspectionDelivery{
			BackingChangePostgresRollbackInspectionDelivery: delivery,
		}}); !handled ||
			(err == nil) != want {
			t.Fatalf("unexpected inspection delivery outcome: %t, %v", handled, err)
		}
	}
	bad := &agentpb.BackingChangePostgresRollbackInspectionDelivery{
		Accepted:         proto.CloneOf(request),
		OriginalArtifact: bytes.Clone(original),
	}
	bad.Accepted.FenceRevision++
	discard := bad.OriginalArtifact
	deliver(bad, false)
	if len(bad.OriginalArtifact) != 0 || !bytes.Equal(discard, make([]byte, len(discard))) {
		t.Fatal("wrong-scope private material was not cleared")
	}
	delivery := &agentpb.BackingChangePostgresRollbackInspectionDelivery{
		Accepted:         request,
		OriginalArtifact: bytes.Clone(original),
	}
	transit := delivery.OriginalArtifact
	deliver(delivery, true)
	select {
	case result := <-returned:
		if result.err != nil || len(result.material.CandidateRuntime) != 0 || len(result.material.PriorRuntime) != 0 ||
			!bytes.Equal(
				result.material.OriginalArtifact,
				original,
			) || !bytes.Equal(transit, make([]byte, len(transit))) {
			t.Fatalf("inspection material was not digest-verified, moved and scoped: err=%v", result.err)
		}
		owned := result.material.OriginalArtifact
		result.material.Clear()
		if len(result.material.OriginalArtifact) != 0 || !bytes.Equal(owned, make([]byte, len(owned))) {
			t.Fatal("worker material was not cleared")
		}
	case <-ctx.Done():
		t.Fatal("inspection material was not accepted")
	}
}
