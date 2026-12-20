package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BAK-24: the pre-start acknowledgement must match the pending writer and
// stage byte-for-byte, and a later lookup returns that exact earlier record.
func TestNativeMySQLLoaderRoutesExactCommittedObservation(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	effect := backingchange.Effect{Plan: attempt.Input, Sequence: 1, Step: backingchange.VerifyCandidate}
	const grantRevision, loaderRevision = 18, 19
	observed := executionplan.MySQLLoaderObservation{ContainerID: strings.Repeat("a", 64),
		StartedAtUnixNano: assigned.Add(time.Millisecond).
			UnixNano(),
		ServerUUID:    "11111111-2222-3333-4444-555555555555",
		ServerVersion: "8.4.13", StageVolumeName: "gp-mysql-instance-" + strings.ToLower(attempt.ID),
		StageDevice: 5, StageInode: 11, ArtifactSHA256: strings.Repeat("b", 64), ArchiveTreeSHA256: strings.Repeat("c", 64),
		HelperID: strings.Repeat("d", 64), HelperRequestSHA256: strings.Repeat("e", 64)}
	wire, err := executionplan.EncodeMySQLLoaderObservation(observed)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request := func() *agentpb.BackingChangeMySQLLoaderRequest {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing.GetBackingChangeMysqlLoaderRequest()
		case <-ctx.Done():
			t.Fatal("MySQL loader request did not reach the native stream")
			return nil
		}
	}
	send := func(ack *agentpb.BackingChangeMySQLLoaderAck) error {
		t.Helper()
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlLoaderAck{
				BackingChangeMysqlLoaderAck: ack,
			}},
		)
		if !handled {
			t.Fatal("native stream did not recognize the loader acknowledgement")
		}
		return err
	}
	result := make(chan error, 1)
	go func() {
		result <- exchange.RecordBackingChangeMySQLLoader(ctx, attempt, effect, grantRevision, observed)
	}()
	outgoing := request()
	if !outgoing.GetScope().GetLookup() || outgoing.GetLookup() || !proto.Equal(outgoing.GetRecord(), wire) ||
		!proto.Equal(
			outgoing.GetScope().GetAttempt(),
			start.GetAttempt(),
		) || outgoing.GetScope().GetEffectSequence() != 1 ||
		outgoing.GetScope().GetGrantRevision() != grantRevision {
		t.Fatalf("loader record changed its scope or proof: %v", outgoing)
	}
	ack := &agentpb.BackingChangeMySQLLoaderAck{Attempt: start.GetAttempt(), GrantRevision: grantRevision,
		Observation: wire, LoaderRevision: loaderRevision}
	for _, edit := range []func(*agentpb.BackingChangeMySQLLoaderAck){
		func(value *agentpb.BackingChangeMySQLLoaderAck) { value.Observation.StageInode++ },
		func(value *agentpb.BackingChangeMySQLLoaderAck) { value.Observation.HelperRequestSha256[0] ^= 0xff },
		func(value *agentpb.BackingChangeMySQLLoaderAck) { value.GrantRevision-- },
		func(value *agentpb.BackingChangeMySQLLoaderAck) { value.LoaderRevision = grantRevision },
		func(value *agentpb.BackingChangeMySQLLoaderAck) { value.Attempt.AttemptId = "foreign" },
	} {
		changed := proto.CloneOf(ack)
		edit(changed)
		if err := send(changed); err == nil {
			t.Fatal("changed owner, loader, grant or inode satisfied the pending record")
		}
	}
	if err := send(ack); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("original committed record was not acknowledged")
	}

	type lookupResult struct {
		observed *executionplan.MySQLLoaderObservation
		err      error
	}
	lookup := make(chan lookupResult, 1)
	go func() {
		stored, err := exchange.LookupBackingChangeMySQLLoader(ctx, attempt, effect, grantRevision)
		lookup <- lookupResult{observed: stored, err: err}
	}()
	outgoing = request()
	if !outgoing.GetLookup() || outgoing.GetScope().GetGrantRevision() != grantRevision {
		t.Fatalf("lookup lost its original grant scope: %v", outgoing)
	}
	if err := send(ack); err == nil {
		t.Fatal("late record response satisfied a loader lookup")
	}
	saved := proto.CloneOf(ack)
	saved.Lookup = true
	if err := send(saved); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-lookup:
		if got.err != nil || got.observed == nil || *got.observed != observed {
			t.Fatalf("lookup lost the exact previously committed loader: %+v %v", got.observed, got.err)
		}
	case <-ctx.Done():
		t.Fatal("lookup did not receive committed loader")
	}
}
