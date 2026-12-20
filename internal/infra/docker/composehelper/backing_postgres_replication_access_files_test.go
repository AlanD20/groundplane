package composehelper

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestPostgresReplicationAccessFilesPreserveExistingRulesAndBindPrivateBridge(t *testing.T) {
	input := postgresStandbyCreateFixture(t)
	scope := input.Scope
	at := scope.Attempt.StartedAt.Add(10 * time.Second)
	bridge := PostgresReplicationPrivateBridgeObservation{
		network: input.Network, networkID: input.NetworkID, sourceEndpointID: input.SourceEndpointID,
		sourceAddress: input.SourceAddress, standbyAddress: input.StandbyAddress,
		createdAt: at.Add(-time.Second), observedAt: at, attemptID: scope.Attempt.ID,
		plan: scope.Attempt.Input, original: scope.Source.Generation,
	}
	material, tls, err := GeneratePostgresReplicationTLS(scope, input.SourceAddress, input.StandbyAddress, at)
	if err != nil {
		t.Fatal(err)
	}
	defer material.Clear()
	prior := []byte(
		"# existing PostgreSQL access rules\nlocal all postgres peer\nhost all app 10.77.0.0/24 scram-sha-256\n",
	)
	auto := []byte("# retain existing settings\nwork_mem = '16MB'\n")
	compiled, err := CompilePostgresReplicationAccessFiles(scope, bridge, prior, auto, false, material, at)
	if err != nil {
		t.Fatal(err)
	}
	defer compiled.Clear()
	if compiled.TLS != tls || compiled.PriorSourceHBASHA256 != postgresReplicationFileSHA(prior) ||
		!bytes.HasSuffix(compiled.SourceFiles[0].Content, prior) ||
		!bytes.HasPrefix(compiled.SourceFiles[0].Content, []byte("hostssl replication ")) ||
		!bytes.HasPrefix(compiled.SourceFiles[1].Content, auto) ||
		!bytes.Contains(compiled.SourceFiles[1].Content, []byte(compiled.SourceDirectory+"/server.key")) ||
		!bytes.Contains(compiled.StandbyFiles[0].Content, []byte("sslmode=verify-full")) {
		t.Fatal("protected file plan differs from the original HBA or reviewed replication recipe")
	}
	for _, file := range append(compiled.SourceFiles, compiled.StandbyFiles...) {
		if file.Mode != 0o600 || file.Name == "ca.key" {
			t.Fatal("protected files must remain private and the CA signing key must stay ephemeral")
		}
	}
	changed, err := CompilePostgresReplicationAccessFiles(
		scope,
		bridge,
		append(bytes.Clone(prior), []byte("# changed\n")...),
		auto,
		false,
		material,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer changed.Clear()
	if changed.SourceConfig == compiled.SourceConfig || changed.StandbyConfig != compiled.StandbyConfig {
		t.Fatal("the source approval did not change independently with the original HBA")
	}
	foreign := bridge
	foreign.attemptID = strings.Repeat("x", 26)
	if _, err := CompilePostgresReplicationAccessFiles(scope, foreign, prior, auto, false, material, at); err == nil {
		t.Fatal("accepted a private bridge for another Work attempt")
	}
	if _, err := CompilePostgresReplicationAccessFiles(scope, bridge, prior, auto, true, material, at); err == nil {
		t.Fatal("proposed replacing the application's existing TLS configuration")
	}
	if _, err := CompilePostgresReplicationAccessFiles(scope, bridge, prior, auto, false, material, at.Add(15*time.Second)); err == nil {
		t.Fatal("compiled protected access with stale bridge evidence")
	}
}
