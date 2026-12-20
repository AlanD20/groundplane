package executionplan

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLReconnectRejectsPostgresDormantCandidate(t *testing.T) {
	runtime := &agentpb.BackingInstanceRuntime{
		ImageReference: "docker.io/library/mysql:8.4.10@sha256:" + strings.Repeat("a", 64),
	}
	cutover := backingchange.Cutover{
		Receipts: []backingchange.Receipt{
			{Effect: backingchange.Effect{Step: backingchange.VerifyCandidate, Sequence: 1}},
		},
	}
	if got, err := openVerifiedPostgresAssignmentCandidate(nil, backingchange.Plan{}, runtime, cutover); err != nil ||
		got != nil {
		t.Fatalf("MySQL reconnect required a PostgreSQL checkpoint: %#v, %v", got, err)
	}
	foreign := &agentpb.BackingChangeDormantCandidate{ContainerId: strings.Repeat("a", 64)}
	if got, err := openVerifiedPostgresAssignmentCandidate(foreign, backingchange.Plan{}, runtime, cutover); err == nil ||
		got != nil {
		t.Fatalf("MySQL reconnect accepted a PostgreSQL checkpoint: %#v, %v", got, err)
	}
}
