package agentchannel

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	buildversion "github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// The same RemoteImage operation also serves public Fetch. Managed registry
// access must follow the separate live capability of the exact remote process.
func TestManagedGitImageReadinessFollowsAuthenticatedRemoteProcess(t *testing.T) {
	registry := NewRegistry()
	hostID, agentID := ids.New(ids.KindHost), ids.New(ids.KindAgent)
	process := [16]byte{1}
	session, err := registry.Open(t.Context(), agentID, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := session.RecordProcessAuthentication(&agentpb.Authenticate{
		AgentId: agentID, ExecutionPlanSchema: executionplan.SchemaVersion, ChannelSchema: agentprotocol.SchemaVersion,
		ProcessGeneration: process[:],
	}); err != nil {
		t.Fatal(err)
	}
	source := buildversion.BuildProvenance{}
	if err := session.recordRemoteGitImageReady(time.Now(), 1, "qa", source, 2); err == nil {
		t.Fatal("a local Agent published the remote capability")
	}
	session.remote = &remoteSession{initial: remotehost.Authorization{
		Identity: remotehost.Identity{HostID: hostID, AgentID: agentID, Generation: 3}, HostRevision: 5,
	}}
	publish := func(at time.Time) {
		t.Helper()
		if err := session.recordRemoteGitImageReady(at, 1, "qa", source, 2); err != nil {
			t.Fatal(err)
		}
	}
	ready := func() bool {
		enrollment, ok := registry.ManagedGitImageEnrollment(hostID, agentID, process)
		return ok && enrollment == session.remote.initial
	}
	publish(time.Now().Add(-time.Minute))
	if ready() {
		t.Fatal("an expired Ready report authorized managed Fetch")
	}
	publish(time.Now())
	_, wrongProcess := registry.ManagedGitImageEnrollment(hostID, agentID, [16]byte{2})
	_, wrongHost := registry.ManagedGitImageEnrollment(ids.New(ids.KindHost), agentID, process)
	if !ready() || wrongProcess || wrongHost {
		t.Fatal("managed Fetch readiness did not match the exact Host and process")
	}
	resume, err := registry.PauseAssignments(t.Context(), agentID, 3)
	if err != nil {
		t.Fatal(err)
	}
	paused := ready()
	resume()
	if paused || !ready() {
		t.Fatal("paused session continued to admit managed Fetch")
	}
	if err := session.RecordReady(time.Now(), 1, "qa", source); err != nil || ready() {
		t.Fatal("ordinary subsequent Ready retained the withdrawn managed capability")
	}
	publish(time.Now())
	replacement, err := registry.Open(t.Context(), agentID, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	if ready() {
		t.Fatal("replacement inherited a prior session's managed Fetch capability")
	}
}
