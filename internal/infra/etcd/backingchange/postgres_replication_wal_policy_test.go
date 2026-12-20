package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestPostgresReplicationWALPolicySerializesInstallationWithBridgeCreation(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeLedgerFixture(t, true)
	first, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verify := store.commit(t, first.Change)
	at := now.Add(time.Second)
	scope, err := repository.loadPostgresReplicationBridgeScope(ctx, ref, store.revision, verify, at)
	if err != nil {
		t.Fatal(err)
	}
	create := change.PostgresReplicationPrivateBridgePreflight{Action: change.PostgresReplicationBridgeCreate,
		Scope: scope.Ref, Source: scope.Source, ServingNetworksSHA256: strings.Repeat("d", 64), ObservedAt: at}
	concurrent, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(ctx, ref, store.revision, verify,
		create.Action, &create, at)
	if err != nil {
		t.Fatal(err)
	}
	proposal := change.PostgresReplicationWALPolicyPreflight{Intent: scope.SlotIntent,
		Source:     postgres16protocol.ReplicationIdentity{SystemID: "886621221", Timeline: 1, FlushLSN: "0/1234"},
		ObservedAt: at, ConfigLoadedAt: at.Add(-time.Hour), CurrentLimit: -1,
		ProposedLimit:   scope.SlotIntent.MaximumRetainedWALBytes / (1 << 20) * (1 << 20),
		PriorAutoSHA256: strings.Repeat("a", 64), NextAutoSHA256: strings.Repeat("b", 64)}
	for _, corrupt := range []func(*change.PostgresReplicationWALPolicyPreflight){
		func(policy *change.PostgresReplicationWALPolicyPreflight) { policy.Intent.Slot += "0" },
		func(policy *change.PostgresReplicationWALPolicyPreflight) { policy.CurrentLimit = policy.ProposedLimit },
		func(policy *change.PostgresReplicationWALPolicyPreflight) {
			policy.ObservedAt = now.Add(-time.Nanosecond)
		},
	} {
		bad := proposal
		corrupt(&bad)
		if _, err := repository.PreparePostgresReplicationWALPolicyInstall(ctx, ref, store.revision, verify, &bad, at); err == nil {
			t.Fatal("foreign or unnecessary installation proposal opened the grant")
		}
	}
	prepared, err := repository.PreparePostgresReplicationWALPolicyInstall(
		ctx,
		ref,
		store.revision,
		verify,
		&proposal,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Replay ||
		prepared.Evidence.Validate() != nil {
		t.Fatalf("expected the fresh WAL grant: %v", err)
	}
	granted := store.commit(t, prepared.Change)
	keys := postgresReplicationWALPolicyKeys(ref.WorkID)
	markFixtureFirstVersion(store, keys[0])
	if result, err := store.Transact(ctx, concurrent.Change.Conditions, concurrent.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("a previously prepared bridge raced unresolved WAL authority: %+v %v", result, err)
	}
	if _, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(ctx, ref, store.revision, verify,
		create.Action, &create, at); err == nil {
		t.Fatal("bridge opened before the WAL receipt")
	}
	replay, err := repository.PreparePostgresReplicationWALPolicyInstall(
		ctx,
		ref,
		store.revision,
		verify,
		nil,
		at.Add(time.Second),
	)
	if err != nil || replay.ReplayRevision != granted || replay.Grant.Revision != granted || !replay.Grant.Replay ||
		replay.Evidence != prepared.Evidence || len(replay.Change.Mutations) != 0 {
		t.Fatalf("lost ACK did not reopen only the immutable grant: %v", err)
	}
	observed := change.PostgresReplicationWALInstalled{GrantRevision: granted,
		PriorFile: change.PostgresStorageIdentity{
			Device: 1,
			Inode:  2,
		}, ActiveFile: change.PostgresStorageIdentity{Device: 1, Inode: 3},
		ActiveAutoSHA256: proposal.NextAutoSHA256, Source: proposal.Source, WALKeepLimit: proposal.ProposedLimit,
		ConfigLoadedAt: at.Add(time.Second), ObservedAt: at.Add(2 * time.Second)}
	bad := observed
	bad.WALKeepLimit++
	if _, err := repository.PreparePostgresReplicationWALPolicyInstalled(ctx, ref, store.revision, verify, bad, observed.ObservedAt); err == nil {
		t.Fatal("a different loaded limit became the accepted receipt")
	}
	installed, err := repository.PreparePostgresReplicationWALPolicyInstalled(
		ctx,
		ref,
		store.revision,
		verify,
		observed,
		observed.ObservedAt,
	)
	if err != nil || len(installed.Change.Mutations) != 1 || installed.Evidence.Validate() != nil {
		t.Fatalf("exact loaded setting did not produce immutable evidence: %v", err)
	}
	installedRevision := store.commit(t, installed.Change)
	markFixtureFirstVersion(store, keys[1])
	receipt, err := repository.PreparePostgresReplicationWALPolicyInstalled(
		ctx,
		ref,
		store.revision,
		verify,
		observed,
		observed.ObservedAt.Add(time.Second),
	)
	if err != nil || receipt.ReplayRevision != installedRevision || receipt.Evidence != installed.Evidence ||
		receipt.RecordedAt != installed.RecordedAt || len(receipt.Change.Mutations) != 0 {
		t.Fatalf("lost receipt ACK did not reopen exact evidence: %v", err)
	}
	if _, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(ctx, ref, store.revision, verify,
		create.Action, &create, observed.ObservedAt); err == nil {
		t.Fatal("bridge accepted a preflight older than the WAL receipt")
	}
	create.ObservedAt = observed.ObservedAt.Add(time.Second)
	commitTestPostgresReplicationBridgeGrant(t, store, repository, ref, verify, create, create.ObservedAt)
	if _, err := repository.PreparePostgresReplicationWALPolicyInstall(ctx, ref, store.revision, verify, nil, create.ObservedAt); err == nil {
		t.Fatal("WAL installation authority reopened after bridge creation")
	}
}
