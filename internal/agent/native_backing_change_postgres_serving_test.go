package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeBackingChangePostgresServingBindsEndpointAndProcess(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	volume := ids.New(ids.KindVolume)
	prepared := executionplan.DormantBackingCandidate{
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)},
		ArtifactID: ids.New(
			ids.KindConfig,
		), ContainerID: strings.Repeat("a", 64), LocalImageID: "sha256:" + strings.Repeat("b", 64),
		ConfigSHA256: sha256.Sum256([]byte("resolved config")), DataVolumeID: volume,
		DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
	}
	generation, err := prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	started := executionplan.StartedBackingPostgresCandidate{
		Prepared:   prepared,
		StartedAt:  assigned.Add(time.Millisecond),
		Network:    network,
		NetworkID:  strings.Repeat("c", 64),
		EndpointID: strings.Repeat("e", 64),
		Address:    "10.35.0.2",
	}
	observation := executionplan.PostgresServingObservation{Candidate: started, ServerVersion: "16.13",
		PostmasterStartedAt: started.StartedAt.Add(time.Millisecond), ObservedAt: time.Now().UTC()}
	proof := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("f", 64)}
	endpoint := backingchange.Receipt{
		Effect: backingchange.Effect{Plan: attempt.Input, Sequence: 5, Step: backingchange.SwitchEndpoint,
			Target: generation},
		Observed: generation,
		Proof:    proof,
	}
	effect := backingchange.Effect{
		Plan:     attempt.Input,
		Sequence: 6,
		Step:     backingchange.VerifyServing,
		Target:   generation,
		After:    proof,
	}
	const grant = 21
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	wrongEndpoint := endpoint
	wrongEndpoint.Proof.ID = ids.New(ids.KindPlan)
	if _, err := encodeNativePostgresServingReport(ctx, attempt, effect, grant, wrongEndpoint, observation); err == nil {
		t.Fatal("foreign endpoint receipt accepted as serving prerequisite")
	}
	managedEffect, managedEndpoint := effect, endpoint
	managedEffect.EndpointEpoch, managedEndpoint.Effect.EndpointEpoch, managedEndpoint.ObservedEndpointEpoch = 2, 2, 2
	if _, err := encodeNativePostgresServingReport(ctx, attempt, managedEffect, grant, managedEndpoint, observation); err != nil {
		t.Fatalf("Managed serving report rejected the exact committed endpoint epoch: %v", err)
	}
	managedEndpoint.ObservedEndpointEpoch--
	if _, err := encodeNativePostgresServingReport(ctx, attempt, managedEffect, grant, managedEndpoint, observation); err == nil {
		t.Fatal("Managed serving report accepted a stale endpoint epoch")
	}
	wrongObservation := observation
	wrongObservation.PostmasterStartedAt = assigned
	if _, err := encodeNativePostgresServingReport(ctx, attempt, effect, grant, endpoint, wrongObservation); err == nil {
		t.Fatal("postmaster observation predating candidate accepted")
	}
	type result struct {
		proof    workexecution.Input
		revision int64
		err      error
	}
	returned := make(chan result, 1)
	go func() {
		proof, revision, err := exchange.ReportBackingChangePostgresServing(
			ctx,
			attempt,
			effect,
			grant,
			endpoint,
			observation,
		)
		returned <- result{proof, revision, err}
	}()
	var report *agentpb.BackingChangePostgresServingReport
	select {
	case outgoing := <-exchange.outgoing:
		report = outgoing.GetBackingChangePostgresServingReport()
	case <-ctx.Done():
		t.Fatal("serving report did not reach native stream")
	}
	if !proto.Equal(report.GetAttempt(), start.GetAttempt()) || report.GetGrantRevision() != grant ||
		!proto.Equal(report.GetStarted(), executionplan.EncodeStartedBackingPostgresCandidate(started)) ||
		report.GetServerVersion() != observation.ServerVersion || report.GetPostmasterStartedAtUnixNano() != observation.PostmasterStartedAt.UnixNano() ||
		report.GetObservedAtUnixNano() != observation.ObservedAt.UnixNano() {
		t.Fatalf("outbound serving report changed exact observation: %v", report)
	}
	send := func(ack *agentpb.BackingChangePostgresServingAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresServingAck{
				BackingChangePostgresServingAck: ack,
			}},
		)
	}
	ack := &agentpb.BackingChangePostgresServingAck{
		Accepted:        report,
		ReceiptRevision: grant + 1,
		ProofId:         proof.ID,
		ProofSha256:     proof.SHA256,
	}
	wrong := proto.CloneOf(ack)
	wrong.Accepted.PostmasterStartedAtUnixNano++
	if handled, err := send(wrong); !handled || err == nil {
		t.Fatalf("substituted postmaster observation satisfied pending report: %t, %v", handled, err)
	}
	wrong = proto.CloneOf(ack)
	wrong.ReceiptRevision = grant
	if handled, err := send(wrong); !handled || err == nil {
		t.Fatalf("uncommitted serving receipt satisfied pending report: %t, %v", handled, err)
	}
	if handled, err := send(ack); !handled || err != nil {
		t.Fatalf("exact committed receipt refused: %t, %v", handled, err)
	}
	select {
	case got := <-returned:
		if got.err != nil || got.revision != ack.GetReceiptRevision() || got.proof != proof {
			t.Fatalf("lost committed serving receipt: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("serving exchange did not return committed receipt")
	}
	t.Run("protected credential delivery", func(t *testing.T) {
		scope := &agentpb.BackingChangePostgresServingAccessScope{Observed: report,
			EndpointProof: postgrescandidateaccess.EncodeServingReference(endpoint.Proof)}
		testPostgresServingPasswordDelivery(t, exchange, scope, endpoint.Proof)
	})
	t.Run("replacement owns encrypted delivery for original attempt", func(t *testing.T) {
		replacement := newNativeExchange(t.Context(), nil)
		defer replacement.close()
		replacement.identity = exchange.identity
		replacement.identity.Generation++
		scope := &agentpb.BackingChangePostgresServingAccessScope{Observed: report,
			EndpointProof: postgrescandidateaccess.EncodeServingReference(endpoint.Proof),
			Replacement: postgrescandidateaccess.EncodeServingReplacement(postgrescandidateaccess.ServingReplacement{
				Identity: replacement.identity, AuthorizationRevision: grant + 10, ExpiresAt: time.Now().UTC().Add(time.Minute),
			})}
		testPostgresServingPasswordDelivery(t, replacement, scope, endpoint.Proof)
	})
}

func testPostgresServingPasswordDelivery(t *testing.T, exchange *nativeExchange,
	scope *agentpb.BackingChangePostgresServingAccessScope, review workexecution.Input,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	password := []byte(base64.RawURLEncoding.EncodeToString(make([]byte, 32)))
	var borrowed []byte
	results := make(chan error, 1)
	go func() {
		results <- exchange.usePostgresServingPassword(ctx, scope, review,
			postgrescandidateaccess.Generation{AttachID: ids.New(ids.KindAttach), Revision: 7,
				CiphertextSHA256: strings.Repeat("a", 64)}, func(plaintext []byte) error {
				borrowed = plaintext
				if !bytes.Equal(plaintext, password) {
					return invalidNativePostgresServing()
				}
				return nil
			})
	}()
	var request *agentpb.BackingChangePostgresServingPasswordRequest
	select {
	case outgoing := <-exchange.outgoing:
		request = outgoing.GetBackingChangePostgresServingPasswordRequest()
	case <-ctx.Done():
		t.Fatal("serving credential request did not reach native stream")
	}
	if !proto.Equal(request.GetScope(), scope) {
		t.Fatal("credential request changed the original attempt or replacement authorization")
	}
	send := func(echo *agentpb.BackingChangePostgresServingPasswordRequest, ciphertext []byte) (bool, error) {
		reply := &agentpb.BackingChangePostgresServingPasswordDelivery{Request: echo, Ciphertext: ciphertext}
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresServingPasswordDelivery{
				BackingChangePostgresServingPasswordDelivery: reply,
			}},
		)
	}
	seal := func(bound *agentpb.BackingChangePostgresServingPasswordRequest) []byte {
		binding, err := postgrescandidateaccess.OpenServingPasswordBinding(bound, exchange.identity)
		if err != nil {
			t.Fatal(err)
		}
		digest, err := binding.Digest()
		if err != nil {
			t.Fatal(err)
		}
		frame := append(append([]byte(nil), digest[:]...), password...)
		defer clear(frame)
		encrypted, err := ageinfra.Encrypt(bound.GetRecipient(), frame)
		if err != nil {
			t.Fatal(err)
		}
		return encrypted
	}
	foreign := proto.CloneOf(request)
	foreign.Scope.Observed.GrantRevision++
	if handled, err := send(foreign, seal(foreign)); !handled || err == nil {
		t.Fatalf("another serving grant satisfied pending credentials: %t, %v", handled, err)
	}
	if request.GetScope().GetReplacement() != nil {
		foreign = proto.CloneOf(request)
		foreign.Scope.Replacement.Generation++
		ciphertext := seal(request)
		if handled, err := send(foreign, ciphertext); !handled || err == nil ||
			!bytes.Equal(ciphertext, make([]byte, len(ciphertext))) {
			t.Fatalf("wrong replacement generation was accepted or retained credential material: %t, %v", handled, err)
		}
	}
	if handled, err := send(request, seal(request)); !handled || err != nil {
		t.Fatalf("exact protected credential delivery rejected: %t, %v", handled, err)
	}
	select {
	case err := <-results:
		if err != nil || len(borrowed) == 0 || !bytes.Equal(borrowed, make([]byte, len(password))) {
			t.Fatalf("serving password missing or retained after use: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("serving password exchange did not return")
	}
	go func() {
		results <- exchange.usePostgresServingPassword(ctx, scope, review,
			postgrescandidateaccess.Generation{AttachID: request.GetCredentialAttachId(), Revision: request.GetFactsRevision(),
				CiphertextSHA256: strings.Repeat("a", 64)}, func([]byte) error {
				borrowed = nil
				return nil
			})
	}()
	select {
	case outgoing := <-exchange.outgoing:
		next := outgoing.GetBackingChangePostgresServingPasswordRequest()
		oldScope := proto.CloneOf(next)
		oldScope.FactsRevision++
		if handled, err := send(next, seal(oldScope)); !handled || err != nil {
			t.Fatalf("the matching transport should reject the stale binding during decryption: %t, %v", handled, err)
		}
	case <-ctx.Done():
		t.Fatal("next serving credential request did not reach native stream")
	}
	select {
	case err := <-results:
		if err == nil || borrowed == nil {
			t.Fatalf("replayed ciphertext exposed an unapproved password: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("replayed serving password exchange did not return")
	}
}
