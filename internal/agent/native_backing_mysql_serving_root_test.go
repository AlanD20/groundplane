package agent

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeMySQLServingRootBindsHandoffGenerationAndAssignedHost(t *testing.T) {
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
	scope := MySQLCandidateBootstrapScope{TaskID: attempt.TaskID, WorkItemID: attempt.WorkItemID,
		AttemptID: attempt.ID, Executor: attempt.Executor, Deadline: attempt.Deadline, GrantRevision: 42,
		Effect:       backingchange.Effect{Plan: attempt.Input, Step: backingchange.VerifyCandidate, Sequence: 1},
		RuntimeInput: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}}
	pin := &agentpb.BackingInstanceMySQLServingRoot{
		EntryId:             ids.New(ids.KindEnvEntry),
		GenerationId:        ids.New(ids.KindConfig),
		EncryptedGeneration: &agentpb.RevisionDigest{ModRevision: 18, Sha256: bytes.Repeat([]byte{0xac}, 32)},
	}
	shutdown := [32]byte{0xcc}
	forged := scope
	forged.Effect.Step = backingchange.EnableCandidate
	if err := exchange.useMySQLCandidateServingRoot(ctx, attempt, forged, pin, shutdown, func([]byte) error {
		t.Fatal("later effect reached private credential consumer")
		return nil
	}); err == nil {
		t.Fatal("later effect requested the MySQL serving root")
	}
	result := make(chan error, 1)
	go func() {
		result <- exchange.useMySQLCandidateServingRoot(ctx, attempt, scope, pin, shutdown, func(password []byte) error {
			if !bytes.Equal(password, []byte("example root password")) {
				t.Error("reviewed credential was not delivered to its matching consumer")
			}
			return nil
		})
	}()
	var request *agentpb.BackingChangeMySQLServingRootRequest
	select {
	case outgoing := <-exchange.outgoing:
		request = outgoing.GetBackingChangeMysqlServingRootRequest()
	case <-ctx.Done():
		t.Fatal("MySQL serving root request did not reach the Agent stream")
	}
	if !proto.Equal(request.GetRoot(), pin) || !bytes.Equal(request.GetShutdownIntentSha256(), shutdown[:]) {
		t.Fatal("request lost the reviewed serving root or shutdown intent")
	}
	send := func(req *agentpb.BackingChangeMySQLServingRootRequest) (*agentpb.BackingChangeMySQLServingRootDelivery, []byte, error) {
		t.Helper()
		password := []byte("example root password")
		delivery := &agentpb.BackingChangeMySQLServingRootDelivery{Request: req, Password: password}
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlServingRootDelivery{
				BackingChangeMysqlServingRootDelivery: delivery,
			}},
		)
		if !handled {
			t.Fatal("Agent stream did not recognize the serving root reply")
		}
		return delivery, password, err
	}
	assertCleared := func(delivery *agentpb.BackingChangeMySQLServingRootDelivery, alias []byte) {
		t.Helper()
		if delivery.Password != nil || !bytes.Equal(alias, make([]byte, len(alias))) {
			t.Fatal("serving root reply retained plaintext")
		}
	}
	for _, edit := range []func(*agentpb.BackingChangeMySQLServingRootRequest){
		func(r *agentpb.BackingChangeMySQLServingRootRequest) { r.Root.GenerationId = ids.New(ids.KindConfig) },
		func(r *agentpb.BackingChangeMySQLServingRootRequest) { r.ShutdownIntentSha256[0] ^= 0xff },
		func(r *agentpb.BackingChangeMySQLServingRootRequest) {
			r.Scope.Scope.Attempt.HostId = ids.New(ids.KindHost)
		},
	} {
		changed := proto.CloneOf(request)
		edit(changed)
		delivery, alias, err := send(changed)
		if err == nil {
			t.Fatal("substituted root, host or shutdown intent satisfied the waiting attempt")
		}
		assertCleared(delivery, alias)
	}
	delivery, alias, err := send(request)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("exact serving root reply did not complete")
	}
	assertCleared(delivery, alias)

	delivery, alias, err = send(request)
	if err == nil {
		t.Fatal("unsolicited root replay was retained")
	}
	assertCleared(delivery, alias)
}
