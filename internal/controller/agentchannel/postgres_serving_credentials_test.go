package agentchannel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type postgresServingRouteTestOwner struct {
	PostgresCandidateCredentialOwner
	identity workexecution.Identity
	request  *agentpb.BackingChangePostgresServingPasswordRequest
	cipher   []byte
}

func (owner *postgresServingRouteTestOwner) PostgresServingPassword(_ context.Context,
	auth agentregistration.WorkAuthorization, request *agentpb.BackingChangePostgresServingPasswordRequest,
) ([]byte, error) {
	owner.identity, owner.request = auth.Identity(), request
	owner.cipher = []byte("recipient-encrypted fixture")
	return owner.cipher, nil
}

func TestInterruptedPostgresServingPasswordChannelUsesReplacementDeadline(t *testing.T) {
	server, original, peer, store := nativeDispatchFixture(t)
	ctx := t.Context()
	identities, err := agentregistration.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	process := [16]byte{2}
	replacement, err := identities.RegisterWorkProcess(
		ctx,
		original.agentID,
		1,
		process,
		workexecution.AgentConcurrency{
			Tasks:             1,
			OperationsPerTask: 1,
		},
		[]workexecution.Operation{workexecution.BackingChange},
	)
	if err != nil {
		t.Fatal(err)
	}
	session, err := original.registry.Open(ctx, original.agentID, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	if err := session.RecordProcessAuthentication(&agentpb.Authenticate{AgentId: replacement.AgentID,
		ExecutionPlanSchema: executionplan.SchemaVersion, ChannelSchema: agentprotocol.SchemaVersion, ProcessGeneration: process[:]}); err != nil {
		t.Fatal(err)
	}
	owner := &postgresServingRouteTestOwner{}
	server.postgresCandidateCredentials = owner
	server.backingChangeGrants = &interruptedServingRouteOwner{}
	now := time.Now().UTC()
	request := interruptedPostgresServingPasswordFixture(t, peer.attempt, replacement, now)
	send := func(session *Session, request *agentpb.BackingChangePostgresServingPasswordRequest) (*backupSecretSendStream, error) {
		t.Helper()
		stream := &backupSecretSendStream{ctx: ctx}
		handled, err := server.respondToPostgresServingAccess(stream, session, 1, &agentpb.AgentMessage{
			Payload: &agentpb.AgentMessage_BackingChangePostgresServingPasswordRequest{
				BackingChangePostgresServingPasswordRequest: request,
			},
		})
		if !handled {
			t.Fatal("serving credential route did not consume typed request")
		}
		return stream, err
	}
	stream, err := send(original, request)
	if err == nil || stream.calls != 0 || owner.request != nil {
		t.Fatal("retired original Agent reached replacement password delivery")
	}
	foreign := proto.CloneOf(request)
	foreign.Scope.Replacement.Generation++
	stream, err = send(session, foreign)
	if err == nil || stream.calls != 0 || owner.request != nil {
		t.Fatal("current session reached password owner with a different recovery generation")
	}
	stream, err = send(session, request)
	if err != nil || stream.calls != 1 || owner.identity != replacement || owner.request != request {
		t.Fatalf("current replacement lost an otherwise valid post-forward-deadline delivery: %v", err)
	}
	response := stream.sent[0].GetBackingChangePostgresServingPasswordDelivery()
	if !proto.Equal(response.GetRequest(), request) ||
		string(response.GetCiphertext()) != "recipient-encrypted fixture" ||
		!bytes.Equal(owner.cipher, make([]byte, len(owner.cipher))) {
		t.Fatal("replacement response did not preserve the request or clear the borrowed buffer")
	}
	expired := proto.CloneOf(request)
	expired.Scope.Replacement.ExpiresAtUnixNano = now.Add(-time.Millisecond).UnixNano()
	stream, err = send(session, expired)
	if err == nil || stream.calls != 0 || owner.request != request ||
		!bytes.Equal(owner.cipher, make([]byte, len(owner.cipher))) {
		t.Fatal("channel leaked ciphertext after the replacement authorization expired")
	}
}

func interruptedPostgresServingPasswordFixture(t *testing.T, forward *agentpb.WorkAttemptIdentity,
	replacement workexecution.Identity, now time.Time,
) *agentpb.BackingChangePostgresServingPasswordRequest {
	t.Helper()
	forward = proto.CloneOf(forward)
	forward.AssignedAt = timestamppb.New(now.Add(-time.Hour))
	forward.Deadline = timestamppb.New(now.Add(-time.Minute))
	candidateStart := now.Add(-30 * time.Minute)
	volume := ids.New(ids.KindVolume)
	name, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	reference := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	candidate := executionplan.StartedBackingPostgresCandidate{Prepared: executionplan.DormantBackingCandidate{
		Input: reference, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("b", 64),
		LocalImageID: "sha256:" + strings.Repeat("c", 64), ConfigSHA256: sha256.Sum256([]byte("exact config")),
		DataVolumeID: volume, DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
	}, StartedAt: candidateStart, Network: name, NetworkID: strings.Repeat("d", 64),
		EndpointID: strings.Repeat("e", 64), Address: "10.10.0.2"}
	facts := sha256.Sum256([]byte("exact credential generation"))
	return &agentpb.BackingChangePostgresServingPasswordRequest{
		Scope: &agentpb.BackingChangePostgresServingAccessScope{
			Observed: &agentpb.BackingChangePostgresServingReport{Attempt: forward, GrantRevision: 20,
				Started: executionplan.EncodeStartedBackingPostgresCandidate(candidate), ServerVersion: "16.13",
				PostmasterStartedAtUnixNano: candidateStart.UnixNano(), ObservedAtUnixNano: now.Add(-time.Second).UnixNano()},
			EndpointProof: postgrescandidateaccess.EncodeServingReference(reference),
			Replacement: postgrescandidateaccess.EncodeServingReplacement(postgrescandidateaccess.ServingReplacement{
				Identity: replacement, AuthorizationRevision: 40, ExpiresAt: now.Add(time.Minute),
			}),
		},
		Review: postgrescandidateaccess.EncodeServingReference(reference), CredentialAttachId: ids.New(ids.KindAttach),
		FactsRevision: 10, FactsCiphertextSha256: facts[:], Recipient: "age1" + strings.Repeat("f", 58),
	}
}
