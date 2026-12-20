package agent

import (
	"bytes"
	"context"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeMySQLPrivateAccessBindsAndClearsCredentialEnvelope(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	t.Cleanup(exchange.close)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	scope, err := backingChangeCandidateScope(ctx, attempt,
		backingchange.Effect{Plan: attempt.Input, Step: backingchange.VerifyCandidate, Sequence: 1}, 42)
	if err != nil {
		t.Fatal(err)
	}
	base := &agentpb.BackingChangeMySQLPrivateAccessRequest{
		Scope: scope, LaunchRevision: 43, LoaderRevision: 44,
		Observed: &agentpb.BackingChangeMySQLPrivateAccessObservation{
			ContainerId: strings.Repeat(
				"a",
				64,
			), PrivateNetworkId: strings.Repeat("f", 64), DataVolume: "gp-mysql-private",
			LocalImageId: "sha256:" + strings.Repeat("b", 64), ServerUuid: "10000000-aaaa-4bbb-8ccc-000000000001",
			ServerVersion: "8.4.3", LoaderId: strings.Repeat("c", 64), CatalogSha256: bytes.Repeat([]byte{1}, 32),
			StartedAtUnixNano: assigned.UnixNano(), ObservedAtUnixNano: assigned.Add(time.Millisecond).UnixNano(), DataDevice: 1, DataInode: 2,
		},
		Action: &agentpb.BackingChangeMySQLPrivateAccessRequest_Review{Review: true},
	}
	credential := &agentpb.BackingChangeMySQLPrivateAccessCredential{
		AttachId:         ids.New(ids.KindAttach),
		FactsRevision:    5,
		CiphertextSha256: bytes.Repeat([]byte{2}, 32),
	}
	review := &agentpb.BackingChangeMySQLPrivateAccessReview{
		Reference:   &agentpb.WorkInputReference{InputId: ids.New(ids.KindPlan), Sha256: bytes.Repeat([]byte{3}, 32)},
		Credentials: []*agentpb.BackingChangeMySQLPrivateAccessCredential{credential},
	}
	generation := composehelper.MySQLRestoreCredentialGeneration{AttachID: credential.GetAttachId(),
		Revision: credential.GetFactsRevision(), CiphertextSHA256: hex.EncodeToString(credential.GetCiphertextSha256())}
	password := []byte("secret retrieved from reviewed encrypted facts")
	for _, substituted := range []bool{false, true} {
		finished := make(chan error, 1)
		var borrowed []byte
		go func() {
			finished <- exchange.openMySQLPrivateAccessCredential(ctx, base, review, generation, func(value []byte) error {
				if substituted || !bytes.Equal(value, password) {
					t.Error("unexpected plaintext reached private candidate")
				}
				borrowed = value
				return nil
			})
		}()
		var request *agentpb.BackingChangeMySQLPrivateAccessRequest
		select {
		case outgoing := <-exchange.outgoing:
			request = outgoing.GetBackingChangeMysqlPrivateAccessRequest()
		case <-ctx.Done():
			t.Fatal("expected scoped MySQL password request")
		}
		binding, err := executionplan.MySQLPrivateAccessPasswordBinding(request)
		if err != nil {
			t.Fatal(err)
		}
		if substituted {
			binding[0] ^= 1
		}
		payload := append(append([]byte(nil), binding[:]...), password...)
		ciphertext, err := ageinfra.Encrypt(request.GetPassword().GetRecipient(), payload)
		clear(payload)
		if err != nil {
			t.Fatal(err)
		}
		ack := &agentpb.BackingChangeMySQLPrivateAccessAck{Accepted: proto.CloneOf(request), Ciphertext: ciphertext}
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlPrivateAccessAck{
				BackingChangeMysqlPrivateAccessAck: ack,
			}},
		)
		if !handled || err != nil {
			t.Fatalf("unexpected native response result %t %v", handled, err)
		}
		select {
		case err := <-finished:
			if (err != nil) != substituted || !substituted && len(borrowed) == 0 {
				t.Fatalf("incorrect credential admission: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("MySQL password consumer did not settle")
		}
		if !bytes.Equal(borrowed, make([]byte, len(borrowed))) || ack.GetCiphertext() != nil ||
			!bytes.Equal(ciphertext, make([]byte, len(ciphertext))) {
			t.Fatal("private access retained borrowed credential data")
		}
	}
}
