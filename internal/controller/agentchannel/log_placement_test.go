package agentchannel

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestOpenLogsOnHostNeverDispatchesToAnotherEnrollment(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	registry := NewRegistry()
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 3}
	first := readyOperatorDiskAgent(t, ctx, registry, identity)
	unrelated := readyOperatorDiskAgent(t, ctx, registry, remotehost.Identity{
		HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: identity.Generation,
	})
	for _, selection := range []LogAgent{
		{HostID: identity.HostID, AgentID: identity.AgentID, EnrollmentGeneration: 2},
		{HostID: identity.HostID, AgentID: identity.AgentID, EnrollmentGeneration: 0},
		{HostID: identity.HostID, AgentID: unrelated.agentID, EnrollmentGeneration: 3},
	} {
		if _, err := registry.OpenLogsOnHost(ctx, testLogScope(), nil, 1, selection); !errors.Is(
			err,
			errs.New(errs.KindStorageUnavailable, ""),
		) {
			t.Fatalf("mismatched Host/Agent/enrollment did not fail before subscribe: %v", err)
		}
	}
	result := make(chan error, 1)
	go func() {
		_, err := registry.OpenLogsOnHost(ctx, testLogScope(), nil, 1,
			LogAgent{HostID: identity.HostID, AgentID: identity.AgentID, EnrollmentGeneration: identity.Generation})
		result <- err
	}()
	select {
	case command := <-first.state.logCommands:
		request := command.message.GetLogSubscribe()
		if request == nil || request.Follow {
			t.Fatal("Host-pinned log inspection did not issue a finite tail")
		}
		command.result <- nil
		if err := first.RecordLogReady(&agentpb.LogReady{RequestId: request.RequestId}); err != nil {
			t.Fatal(err)
		}
	case <-unrelated.state.logCommands:
		t.Fatal("Host-pinned log inspection used an unrelated Agent")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
