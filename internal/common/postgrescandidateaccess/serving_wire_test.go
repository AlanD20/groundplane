package postgrescandidateaccess

import (
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedPostgresServingPasswordBindsReplacementWithoutChangingForwardEncoding(t *testing.T) {
	wire, forward, replacement := postgresServingWireFixture(t)
	ordinary, err := OpenServingPasswordBinding(wire, forward)
	if err != nil {
		t.Fatal(err)
	}
	oldDigest, err := ordinary.Digest()
	if err != nil {
		t.Fatal(err)
	}
	oldFrame := struct {
		Attempt workexecution.Attempt
		Serving struct {
			GrantRevision int64                                    `json:"grant_revision"`
			EndpointProof workexecution.Input                      `json:"endpoint_proof"`
			Observation   executionplan.PostgresServingObservation `json:"observation"`
		}
		Review     workexecution.Input
		Generation Generation
		Recipient  string
	}{Attempt: ordinary.Attempt, Review: ordinary.Review, Generation: ordinary.Generation, Recipient: ordinary.Recipient}
	oldFrame.Serving.GrantRevision, oldFrame.Serving.EndpointProof = ordinary.Serving.GrantRevision, ordinary.Serving.EndpointProof
	oldFrame.Serving.Observation = ordinary.Serving.Observation
	raw, err := json.Marshal(oldFrame)
	if err != nil {
		t.Fatal(err)
	}
	if oldDigest != sha256.Sum256(append([]byte("groundplane/postgres-serving-access/v1/password\x00"), raw...)) {
		t.Fatal("ordinary forward password digest changed")
	}
	if _, err := OpenServingPasswordBinding(wire, replacement.Identity); err == nil {
		t.Fatal("new executor treated unscoped forward password request as its own")
	}
	wire.Scope.Replacement = EncodeServingReplacement(replacement)
	authenticated, err := OpenServingPasswordBinding(wire, replacement.Identity)
	if err != nil || authenticated.Attempt.Executor != forward || authenticated.Serving.Replacement != replacement {
		t.Fatalf("interrupted binding failed to retain exact owners: %v", err)
	}
	replacementDigest, err := authenticated.Digest()
	if err != nil || replacementDigest == oldDigest {
		t.Fatal("interrupted password ciphertext domain reused the forward binding")
	}
	if _, err := OpenServingPasswordBinding(wire, forward); err == nil {
		t.Fatal("retired forward executor accepted the replacement-only request")
	}
	for _, change := range []func(*agentpb.BackingChangePostgresServingPasswordRequest, *workexecution.Identity){
		func(request *agentpb.BackingChangePostgresServingPasswordRequest, identity *workexecution.Identity) {
			request.Scope.Replacement.Generation++
			identity.Generation++
		},
		func(request *agentpb.BackingChangePostgresServingPasswordRequest, _ *workexecution.Identity) {
			request.Scope.Replacement.AuthorizationRevision++
		},
		func(request *agentpb.BackingChangePostgresServingPasswordRequest, _ *workexecution.Identity) {
			request.Scope.Replacement.ExpiresAtUnixNano++
		},
		func(request *agentpb.BackingChangePostgresServingPasswordRequest, _ *workexecution.Identity) {
			request.Recipient = "age1" + strings.Repeat("b", 58)
		},
	} {
		changed, identity := proto.CloneOf(wire), replacement.Identity
		change(changed, &identity)
		binding, err := OpenServingPasswordBinding(changed, identity)
		if err != nil {
			t.Fatal(err)
		}
		digest, err := binding.Digest()
		if err != nil || digest == replacementDigest {
			t.Fatal("changed replacement scope reused the encrypted request digest")
		}
	}
}

func TestInterruptedPostgresServingRejectsForeignAndExpiredRecoveryScope(t *testing.T) {
	wire, forward, replacement := postgresServingWireFixture(t)
	wire.Scope.Replacement = EncodeServingReplacement(replacement)
	started := wire.Scope.Observed.Attempt.Deadline.AsTime().Add(time.Second)
	wire.Scope.Observed.Started.StartedAtUnixNano = started.UnixNano()
	wire.Scope.Observed.PostmasterStartedAtUnixNano = started.UnixNano()
	wire.Scope.Observed.ObservedAtUnixNano = started.Add(time.Second).UnixNano()
	for _, change := range []func(*agentpb.BackingChangePostgresServingReplacement){
		func(recovery *agentpb.BackingChangePostgresServingReplacement) {
			recovery.HostId = ids.New(ids.KindHost)
		},
		func(recovery *agentpb.BackingChangePostgresServingReplacement) {
			recovery.Generation = forward.Generation
		},
		func(recovery *agentpb.BackingChangePostgresServingReplacement) {
			recovery.AuthorizationRevision = wire.Scope.Observed.GrantRevision
		},
		func(recovery *agentpb.BackingChangePostgresServingReplacement) {
			recovery.ExpiresAtUnixNano = wire.Scope.Observed.ObservedAtUnixNano
		},
	} {
		changed := proto.CloneOf(wire)
		change(changed.Scope.Replacement)
		if _, err := ServingRequestRoute("password", changed); err == nil {
			t.Fatal("an unrelated or expired replacement matched the serving request")
		}
	}
	request, attempt, err := OpenAuthenticatedServingScope(wire.Scope, replacement.Identity)
	if err != nil || !request.Observation.ObservedAt.After(attempt.Deadline) {
		t.Fatalf("replacement proof did not keep its separate expiry from the original forward deadline: %v", err)
	}
	if _, err := OpenServingPasswordBinding(wire, replacement.Identity); err != nil {
		t.Fatalf("the bounded post-deadline boot could not open its encrypted credential binding: %v", err)
	}
	proof := ServingAccessProof{EndpointProof: request.EndpointProof, Review: wireReference(wire.Review),
		Serving: request.Observation, CheckCount: 1, ChecksSHA256: strings.Repeat("f", 64)}
	if err := proof.Validate(request, request.Observation.ObservedAt, replacement.ExpiresAt); err != nil {
		t.Fatalf("valid bounded replacement proof refused: %v", err)
	}
	if err := proof.Validate(request, replacement.ExpiresAt, replacement.ExpiresAt.Add(time.Minute)); err == nil {
		t.Fatal("late replacement report reused an expired read-only authorization")
	}
}

func postgresServingWireFixture(t *testing.T) (*agentpb.BackingChangePostgresServingPasswordRequest,
	workexecution.Identity, ServingReplacement,
) {
	t.Helper()
	now := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	owner := workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
		AgentID: ids.New(ids.KindAgent), Generation: 2}
	replacement := ServingReplacement{Identity: owner, AuthorizationRevision: 40, ExpiresAt: now.Add(3 * time.Minute)}
	replacement.Identity.AgentID, replacement.Identity.Generation = ids.New(ids.KindAgent), 3
	reference := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
		Number: 1, Input: reference, Executor: owner, Direction: workexecution.Forward,
		AssignedAt: now, Deadline: now.Add(time.Minute),
	}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	volume := ids.New(ids.KindVolume)
	name, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	candidate := executionplan.StartedBackingPostgresCandidate{Prepared: executionplan.DormantBackingCandidate{
		Input: reference, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("a", 64),
		LocalImageID: "sha256:" + strings.Repeat("b", 64), ConfigSHA256: sha256.Sum256([]byte("captured config")),
		DataVolumeID: volume, DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
	}, StartedAt: now.Add(time.Second), Network: name, NetworkID: strings.Repeat("c", 64),
		EndpointID: strings.Repeat("d", 64), Address: "10.10.0.2"}
	facts := sha256.Sum256([]byte("exact encrypted credential generation"))
	return &agentpb.BackingChangePostgresServingPasswordRequest{
		Scope: &agentpb.BackingChangePostgresServingAccessScope{Observed: &agentpb.BackingChangePostgresServingReport{
			Attempt: wire, GrantRevision: 30, Started: executionplan.EncodeStartedBackingPostgresCandidate(candidate),
			ServerVersion: "16.13", PostmasterStartedAtUnixNano: candidate.StartedAt.UnixNano(),
			ObservedAtUnixNano: now.Add(30 * time.Second).UnixNano(),
		}, EndpointProof: EncodeServingReference(reference)},
		Review: EncodeServingReference(reference), CredentialAttachId: ids.New(ids.KindAttach),
		FactsRevision: 11, FactsCiphertextSha256: facts[:], Recipient: "age1" + strings.Repeat("a", 58),
	}, owner, replacement
}
