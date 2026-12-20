package agentworkjournal

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestPostgresReplicationBridgeCustodySurvivesProcessRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "work")
	journal, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = journal.Close() }()
	attempt, _, _ := postgresTerminalFixture(t)
	started := time.Now().UTC().Add(-time.Second)
	attempt.StartedAt, attempt.AssignedAt, attempt.Deadline = &started, started, started.Add(time.Minute)
	if err := journal.BeginBackingChange(ctx, attempt); err != nil {
		t.Fatal(err)
	}
	custody := PostgresReplicationBridgeCustody{VerifyCandidateRevision: 20,
		Grant: backingchange.PostgresReplicationPrivateBridgeGrant{
			Preflight: backingchange.PostgresReplicationPrivateBridgePreflight{
				Action: backingchange.PostgresReplicationBridgeCreate, Scope: attempt.Input, ObservedAt: started,
				Source: backingchange.RuntimeGeneration{
					Runtime:  attempt.Input,
					VolumeID: ids.New(ids.KindVolume),
				},
				ServingNetworksSHA256: strings.Repeat("b", 64),
			},
			Revision: 21, AdmittedAt: started.Add(100 * time.Millisecond), ExpiresAt: started.Add(10 * time.Second),
		},
	}
	if fresh, err := journal.RetainPostgresReplicationBridge(ctx, attempt, custody); err != nil || !fresh {
		t.Fatalf("the exact fresh grant did not reserve one physical dispatch: %t %v", fresh, err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if fresh, err := journal.RetainPostgresReplicationBridge(ctx, attempt, custody); err != nil || fresh {
		t.Fatalf("an uncertain dispatch was authorized again: %t %v", fresh, err)
	}
	custody.NetworkID = strings.Repeat("c", 64)
	if fresh, err := journal.RetainPostgresReplicationBridge(ctx, attempt, custody); err != nil || fresh {
		t.Fatalf("physical readback could not be retained without fresh authority: %t %v", fresh, err)
	}
	other := custody
	other.NetworkID = strings.Repeat("d", 64)
	if _, err := journal.RetainPostgresReplicationBridge(ctx, attempt, other); err == nil {
		t.Fatal("foreign network replaced exact Docker identity")
	}
	foreignStart := attempt
	wrong := started.Add(time.Millisecond)
	foreignStart.StartedAt = &wrong
	if _, _, err := journal.ReadPostgresReplicationBridgeCustody(ctx, foreignStart); err == nil {
		t.Fatal("another Start reopened bridge custody")
	}
	if got, ok, err := journal.ReadPostgresReplicationBridgeCustody(ctx, attempt); err != nil || !ok || got != custody {
		t.Fatalf("readback changed across journal updates: %t %+v %v", ok, got, err)
	}
}
