package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresReplicationWALReadbackUsesOnlyReplacementAuthority(t *testing.T) {
	scope := postgresReplicationBridgeRetirementWireFixture(t)
	forward, review := scope.Forward, scope.Review
	source, err := review.Source.Reference(scope.Plan.PriorRuntime.ID)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := backingchange.NewPostgresReplicationSlotIntent(forward, *scope.Cutover.Pending, source,
		review.SlotNonce, review.MaximumRetainedWALBytes)
	if err != nil {
		t.Fatal(err)
	}
	at := forward.StartedAt.Add(time.Second)
	lineage := postgres16protocol.ReplicationIdentity{
		SystemID: "7512345678901234567",
		Timeline: 1,
		FlushLSN: "0/2010000",
	}
	policy := backingchange.PostgresReplicationWALPolicyPreflight{Intent: intent, Source: lineage,
		ObservedAt: at, ConfigLoadedAt: at.Add(-time.Second), CurrentLimit: -1, ProposedLimit: intent.MaximumRetainedWALBytes,
		PriorAutoSHA256: strings.Repeat("1", 64), NextAutoSHA256: strings.Repeat("2", 64)}
	grant := backingchange.PostgresReplicationWALInstallGrant{Policy: policy, Actor: forward.Executor,
		VerifyCandidateRevision: scope.VerifyCandidateRevision, Revision: scope.VerifyCandidateRevision + 1,
		AdmittedAt: at, ExpiresAt: at.Add(time.Second), Replay: true}
	scope.WALRecovery = &PostgresReplicationWALRecovery{Grant: grant,
		GrantEvidence: workexecution.Input{ID: forward.Input.ID, SHA256: strings.Repeat("3", 64)}}
	if _, err := EncodePostgresReplicationBridgeRetirementDelivery(scope); err == nil {
		t.Fatal("pre-bridge WAL delivery also carried bridge creation authority")
	}
	scope.Create = backingchange.PostgresReplicationPrivateBridgeGrant{}
	scope.Created, scope.CreatedRevision = backingchange.PostgresReplicationCreatedPrivateBridge{}, 0
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	observed := backingchange.PostgresReplicationWALRecoveryObservation{
		InstallRevision: grant.Revision,
		Source:          lineage,
		ActiveLimit:     -1,
		ConfigLoadedAt:  policy.ConfigLoadedAt,
		ObservedAt:      forward.Deadline.Add(time.Second),
		Custody: backingchange.PostgresReplicationWALFileCustody{State: backingchange.PostgresReplicationWALOriginal,
			PriorFile: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}},
	}
	report, err := EncodePostgresReplicationWALRecoveryRequest(delivery.Scope, observed)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := DecodePostgresReplicationWALRecoveryRequest(report, forward.Executor); err == nil {
		t.Fatal("original Agent accepted the replacement's WAL observation")
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(report, PostgresReplicationBridgeRetirementResult{
		WALObservation: &observed, Revision: grant.Revision + 1,
		Evidence: workexecution.Input{ID: forward.Input.ID, SHA256: strings.Repeat("4", 64)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err != nil ||
		got.WALObservation == nil || *got.WALObservation != observed {
		t.Fatalf("exact WAL custody readback did not reopen: %v", err)
	}
	verifyPostgresReplicationWALUndoWire(t, scope, observed)
	verifyPostgresReplicationWALAfterBridgeWire(t, scope, observed)
}

func verifyPostgresReplicationWALAfterBridgeWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationWALRecoveryObservation,
) {
	t.Helper()
	wal := *scope.WALRecovery
	scope.WALRecovery = &wal
	wal.InstalledRevision, wal.BridgeRetiredRevision = wal.Grant.Revision+1, wal.Grant.Revision+3
	wal.BridgeRetiredEvidence = workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("d", 64)}
	if _, err := EncodePostgresReplicationBridgeRetirementDelivery(scope); err == nil {
		t.Fatal("post-bridge recovery opened without an exact installed receipt")
	}
	wal.InstalledEvidence = workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("e", 64)}
	wal.Installed = backingchange.PostgresReplicationWALInstalled{
		GrantRevision: wal.Grant.Revision,
		PriorFile:     observed.Custody.PriorFile,
		ActiveFile: backingchange.PostgresStorageIdentity{
			Device: observed.Custody.PriorFile.Device,
			Inode:  observed.Custody.PriorFile.Inode + 1,
		},
		ActiveAutoSHA256: wal.Grant.Policy.NextAutoSHA256,
		Source:           observed.Source,
		WALKeepLimit:     wal.Grant.Policy.ProposedLimit,
		ConfigLoadedAt: wal.Grant.AdmittedAt.Add(
			time.Millisecond,
		),
		ObservedAt: wal.Grant.AdmittedAt.Add(2 * time.Millisecond),
	}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	observed.Custody.State, observed.Custody.NextFile = backingchange.PostgresReplicationWALPublished, wal.Installed.ActiveFile
	observed.Custody.StagedAt, observed.ConfigLoadedAt = wal.Grant.AdmittedAt, wal.Installed.ConfigLoadedAt
	observed.ActiveLimit = wal.Installed.WALKeepLimit
	report, err := EncodePostgresReplicationWALRecoveryRequest(delivery.Scope, observed)
	if err != nil {
		t.Fatal(err)
	}
	result := PostgresReplicationBridgeRetirementResult{WALObservation: &observed, Revision: wal.BridgeRetiredRevision,
		Evidence: workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("f", 64)}}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(report, result); err == nil {
		t.Fatal("bridge retirement alone was accepted as an observation receipt")
	}
	result.Revision++
	if _, err := EncodePostgresReplicationBridgeRetirementReply(report, result); err != nil {
		t.Fatal(err)
	}
}

func verifyPostgresReplicationWALUndoWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationWALRecoveryObservation,
) {
	t.Helper()
	wal := *scope.WALRecovery
	wal.UndoObservationRevision = wal.Grant.Revision + 1
	scope.WALRecovery = &wal
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationWALRecoveryRequest(delivery.Scope, observed); err == nil {
		t.Fatal("an undo scope allowed a second observation")
	}
	request, err := EncodePostgresReplicationWALUndoRequest(delivery.Scope, nil)
	if err != nil {
		t.Fatal(err)
	}
	undo := backingchange.PostgresReplicationWALUndoGrant{
		Observation:         observed,
		ObservationRevision: wal.UndoObservationRevision,
		Actor:               scope.Replacement,
		Revision:            wal.UndoObservationRevision + 1,
		AdmittedAt:          observed.ObservedAt,
		ExpiresAt:           observed.ObservedAt.Add(time.Second),
	}
	proof := workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("5", 64)}
	grant, err := EncodePostgresReplicationBridgeRetirementReply(request, PostgresReplicationBridgeRetirementResult{
		WALUndoGrant: &undo, Revision: undo.Revision, Evidence: proof,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(grant, request, scope.Replacement); err != nil ||
		got.WALUndoGrant == nil || *got.WALUndoGrant != undo {
		t.Fatalf("exact WAL undo grant did not reopen: %v", err)
	}
	restored := backingchange.PostgresReplicationWALRestored{UndoRevision: undo.Revision, Actor: scope.Replacement,
		ActiveFile: observed.Custody.PriorFile, Source: observed.Source, ConfigLoadedAt: observed.ConfigLoadedAt,
		ObservedAt: undo.AdmittedAt.Add(time.Second)}
	report, err := EncodePostgresReplicationWALUndoRequest(delivery.Scope, &restored)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(report, PostgresReplicationBridgeRetirementResult{
		WALRestored: &restored, Revision: undo.Revision + 1, Evidence: proof,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err != nil ||
		got.WALRestored == nil || *got.WALRestored != restored {
		t.Fatalf("committed WAL restore could not reopen: %v", err)
	}
	reply.WalUndoGrant = grant.WalUndoGrant
	if _, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err == nil {
		t.Fatal("the final receipt carried an undo grant")
	}
}
