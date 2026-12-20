package agent

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestManagedPostgresRollbackClearsUnexpectedEnableGrantArtifact(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	requested, err := executionplan.EncodeManagedPostgresRollbackEnableRequest(attempt, 30,
		workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("d", 64)})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		request *agentpb.BackingChangeManagedPostgresRollbackEnableRequest
	}{
		{name: "malformed unsolicited response"},
		{name: "valid echo for no pending request", request: requested},
	} {
		t.Run(test.name, func(t *testing.T) {
			artifact := []byte("private retained compose material")
			grant := &agentpb.BackingChangeManagedPostgresRollbackEnableGrant{Accepted: test.request,
				GrantRevision: 32, OriginalArtifact: artifact}
			message := &agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackEnableGrant{
					BackingChangeManagedPostgresRollbackEnableGrant: grant},
			}
			if handled, err := exchange.accept(message); !handled || err == nil {
				t.Fatalf("unexpected response accepted: %t %v", handled, err)
			}
			if len(grant.GetOriginalArtifact()) != 0 || !bytes.Equal(artifact, make([]byte, len(artifact))) {
				t.Fatal("rejected private artifact bytes were not zeroed")
			}
		})
	}
}
