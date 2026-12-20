package agentchannel

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type mysqlServingReplacementAccessPeer struct {
	MySQLPrivateAccessOwner
	identity workexecution.Identity
	request  *agentpb.BackingChangeMySQLServingAccessRequest
	cipher   []byte
}

func (owner *mysqlServingReplacementAccessPeer) MySQLServingAccess(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLServingAccessRequest,
) (*agentpb.BackingChangeMySQLServingAccessAck, error) {
	owner.identity, owner.request = authorization.Identity(), request
	owner.cipher = []byte("recipient-encrypted fixture")
	return &agentpb.BackingChangeMySQLServingAccessAck{Accepted: proto.CloneOf(request), Ciphertext: owner.cipher}, nil
}

func TestMySQLReplacementServingPasswordUsesItsOwnEndpointAndLeaseDeadline(t *testing.T) {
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
	owner := &mysqlServingReplacementAccessPeer{}
	server.mysqlPrivateAccessOwner = owner
	now := time.Now().UTC()
	request := mysqlServingReplacementPasswordFixture(t, peer.attempt, replacement, now)
	message := func(request *agentpb.BackingChangeMySQLServingAccessRequest) *agentpb.AgentMessage {
		return &agentpb.AgentMessage{
			Payload: &agentpb.AgentMessage_BackingChangeMysqlServingAccessRequest{
				BackingChangeMysqlServingAccessRequest: request,
			},
		}
	}
	if handled, reply, err := server.nativeOperationReport(original, 1, message(request)); !handled || err == nil ||
		reply != nil ||
		owner.request != nil {
		t.Fatal("original Agent inherited a replacement password lease")
	}
	foreign := proto.CloneOf(request)
	foreign.EndpointRevision--
	if handled, reply, err := server.nativeOperationReport(session, 1, message(foreign)); !handled || err == nil ||
		reply != nil ||
		owner.request != nil {
		t.Fatal("another endpoint revision reached the password owner")
	}
	handled, reply, err := server.nativeOperationReport(session, 1, message(request))
	ack := reply.GetBackingChangeMysqlServingAccessAck()
	if !handled || err != nil || owner.identity != replacement || owner.request != request ||
		!proto.Equal(ack.GetAccepted(), request) || string(ack.GetCiphertext()) != "recipient-encrypted fixture" {
		t.Fatalf("the exact replacement lost authorized access after the original deadline: %v", err)
	}
	clearNativeOperationReply(reply)
	if ack.GetCiphertext() != nil || !bytes.Equal(owner.cipher, make([]byte, len(owner.cipher))) {
		t.Fatal("delivery did not wipe ciphertext")
	}
	expired := proto.CloneOf(request)
	ended := now.Add(-time.Second)
	expired.Scope.Recovered.AdmittedAtUnixNano = ended.Add(-executionplan.MySQLReplacementReadbackTTL).UnixNano()
	expired.Scope.Recovered.ExpiresAtUnixNano = ended.UnixNano()
	expired.Scope.ObservedAt = timestamppb.New(ended.Add(-time.Second))
	if handled, reply, err := server.mysqlPrivateAccessCheckpoint(session, 1, message(expired)); !handled ||
		err == nil ||
		reply != nil ||
		owner.request != request {
		t.Fatal("expired replacement credentials reached the owner or escaped in an acknowledgment")
	}
}

func mysqlServingReplacementPasswordFixture(t *testing.T, wire *agentpb.WorkAttemptIdentity,
	replacement workexecution.Identity, now time.Time,
) *agentpb.BackingChangeMySQLServingAccessRequest {
	t.Helper()
	wire = proto.CloneOf(wire)
	wire.AssignedAt, wire.Deadline = timestamppb.New(now.Add(-time.Hour)), timestamppb.New(now.Add(-time.Minute))
	original := replacement
	original.Generation = wire.GetExecutorGeneration()
	original.AgentID = wire.GetAgentId()
	attempt, err := workexecution.DecodeAgentAttempt(wire, original)
	if err != nil {
		t.Fatal(err)
	}
	startedAt := now.Add(-30 * time.Minute)
	attempt.StartedAt = &startedAt
	reference := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	}
	volume := ids.New(ids.KindVolume)
	candidate := executionplan.DormantBackingCandidate{
		Input: reference(), ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("b", 64),
		LocalImageID: "sha256:" + strings.Repeat("c", 64), ConfigSHA256: [32]byte{1}, DataVolumeID: volume,
		DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
	}
	generation, err := candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	storage := backingchange.MySQLFenceStorage{Device: 1, Inode: 2, ServerUUID: "11111111-2222-3333-4444-555555555555"}
	start := backingchange.Effect{
		Plan:     attempt.Input,
		Step:     backingchange.EnableCandidate,
		Sequence: 4,
		Target:   generation,
		After:    reference(),
	}
	started, err := executionplan.EncodeMySQLCandidateStartedReport(
		attempt,
		executionplan.MySQLCandidateStartedWireObservation{
			Intent: executionplan.MySQLCandidateStartWireIntent{
				Grant:          start,
				GrantRevision:  20,
				FinalDataProof: start.After,
				Candidate: executionplan.MySQLFinalDataObservation{Candidate: candidate, Storage: storage,
					ConsumerDockerID: strings.Repeat(
						"d",
						64,
					), CatalogSHA256: [32]byte{2}, TreeSHA256: [32]byte{3}, Bytes: 100, Entries: 1},
			},
			DispatchRevision: 21, StartedAt: startedAt.Add(time.Second), ObservedAt: startedAt.Add(2 * time.Second),
			Network: network, EndpointID: strings.Repeat("e", 64), Address: "10.10.0.2",
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := backingchange.Effect{
		Plan:     attempt.Input,
		Step:     backingchange.SwitchEndpoint,
		Sequence: 5,
		Target:   generation,
		After:    reference(),
	}
	endpointReport, err := executionplan.EncodeMySQLDirectEndpointReport(
		started,
		endpoint,
		23,
		startedAt.Add(3*time.Second),
		"mysql",
	)
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{Effect: endpoint, Observed: generation, Proof: reference()}
	endpointAck, err := executionplan.EncodeMySQLDirectEndpointAck(endpointReport, receipt, 24)
	if err != nil {
		t.Fatal(err)
	}
	admitted := now.Add(-time.Second)
	serving, err := executionplan.EncodeMySQLVerifyServingReadbackReport(
		&agentpb.BackingChangeMySQLVerifyServingReadbackScope{
			Endpoint: &agentpb.BackingChangeMySQLCommittedEndpoint{
				Report: endpointReport,
				Ack:    endpointAck,
			}, ForwardStartedAtUnixNano: startedAt.UnixNano(),
			ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
			GrantRevision: 25, LeaseRevision: 26, AdmittedAtUnixNano: admitted.UnixNano(),
			ExpiresAtUnixNano: admitted.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
		},
		executionplan.MySQLServingWireObservation{
			Grant: backingchange.Effect{Plan: attempt.Input, Step: backingchange.VerifyServing,
				Sequence: 6, Target: generation, After: receipt.Proof},
			GrantRevision: 25,
			ObservedAt:    now,
			ServerVersion: "8.4.4",
			ServerUUID:    storage.ServerUUID,
			Source:        reference(),
			Consumers:     reference(),
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return &agentpb.BackingChangeMySQLServingAccessRequest{Scope: serving.GetObserved(), EndpointRevision: 24,
		Action: &agentpb.BackingChangeMySQLServingAccessRequest_Password{
			Password: &agentpb.BackingChangeMySQLPrivateAccessPassword{
				AttachId: ids.New(ids.KindAttach), Recipient: "age1" + strings.Repeat("f", 58), Review: wire.GetInput(),
			},
		},
	}
}
