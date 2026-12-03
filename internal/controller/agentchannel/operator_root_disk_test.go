package agentchannel

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestOperatorRootDiskBindsHostAndGenerationToTheExactSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r := NewRegistry()
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 3}
	session := readyOperatorDiskAgent(t, ctx, r, identity)
	if _, err := r.OperatorChatRootDisk(ctx, identity.HostID, 2); !errors.Is(err, unavailableOperatorDisk()) {
		t.Fatalf("older generation admitted: %v", err)
	}
	if _, err := r.OperatorChatRootDisk(ctx, ids.New(ids.KindHost), 3); !errors.Is(err, unavailableOperatorDisk()) {
		t.Fatalf("wrong host admitted: %v", err)
	}
	type result struct {
		output string
		err    error
	}
	results := make(chan result, 1)
	go func() {
		output, err := r.OperatorChatRootDisk(ctx, identity.HostID, identity.Generation)
		results <- result{output, err}
	}()
	command := nextOperatorDiskCommand(t, ctx, session)
	if !session.operatorDiskCommandCurrent(command) ||
		command.request.GetHostId() != identity.HostID || command.request.GetAgentId() != identity.AgentID ||
		command.request.GetEnrollmentGeneration() != identity.Generation {
		t.Fatal("sent a root disk request to the wrong enrollment")
	}
	other := readyOperatorDiskAgent(t, ctx, r, remotehost.Identity{
		HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: identity.Generation,
	})
	frame := func(id string, used uint64) *agentpb.AgentMessage {
		return &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_OperatorRootDiskResult{
			OperatorRootDiskResult: &agentpb.OperatorRootDiskResult{
				RequestId: id, Available: true, SizeBytes: 16 << 30, UsedBytes: used, FreeBytes: 10 << 30,
			},
		}}
	}
	if err := other.acceptOperatorRootDiskResult(frame(command.request.RequestId, 5<<30)); err != nil {
		t.Fatal(err)
	}
	if err := session.acceptOperatorRootDiskResult(frame(ids.NewULID(), 5<<30)); err != nil {
		t.Fatal(err)
	}
	if err := session.acceptOperatorRootDiskResult(frame(command.request.RequestId, 2<<30)); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-results:
		if got.err != nil || !strings.Contains(got.output, "2 GiB") || strings.Contains(got.output, "5 GiB") {
			t.Fatalf("wrong root disk result: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestOperatorRootDiskDoesNotFollowReconnectedAgent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r := NewRegistry()
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 3}
	first := readyOperatorDiskAgent(t, ctx, r, identity)
	result := make(chan error, 1)
	go func() {
		_, err := r.OperatorChatRootDisk(ctx, identity.HostID, identity.Generation)
		result <- err
	}()
	command := nextOperatorDiskCommand(t, ctx, first)
	readyOperatorDiskAgent(t, ctx, r, identity)
	if first.operatorDiskCommandCurrent(command) {
		t.Fatal("replaced connection still owns the request")
	}
	select {
	case err := <-result:
		if !errors.Is(err, unavailableOperatorDisk()) {
			t.Fatalf("pending root disk call did not fail on disconnect: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func readyOperatorDiskAgent(t *testing.T, ctx context.Context, r *Registry, identity remotehost.Identity) *Session {
	t.Helper()
	session, err := r.Open(ctx, identity.AgentID, identity.Generation)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	remote := remotehost.Authorization{Identity: identity, HostRevision: 7}
	r.mu.Lock()
	session.state.remotePeer = &remoteSession{
		initial:   remote,
		authorize: func(context.Context, tls.ConnectionState) (remotehost.Authorization, error) { return remote, nil },
	}
	session.state.workExecutor = workexecution.Identity{
		Executor: workexecution.Agent, AgentID: identity.AgentID, HostID: identity.HostID, Generation: 1,
	}
	session.state.readyReported, session.state.operatorDiskReady = true, true
	r.mu.Unlock()
	return session
}

func nextOperatorDiskCommand(t *testing.T, ctx context.Context, session *Session) *operatorDiskCommand {
	t.Helper()
	select {
	case command := <-session.state.operatorDiskCommands:
		return command
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}
