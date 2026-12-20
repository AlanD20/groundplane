package executionplan

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationBridgeRetirementSeparatesFreshGrantFromReplay(t *testing.T) {
	scope := postgresReplicationBridgeRetirementWireFixture(t)
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationBridgeRetirementDelivery(delivery, scope.Replacement)
	if err != nil || opened.Created != scope.Created || !opened.Forward.StartedAt.Equal(*scope.Forward.StartedAt) {
		t.Fatalf("reopen exact original creation: %v", err)
	}
	if _, err := OpenPostgresReplicationBridgeRetirementDelivery(delivery, scope.Forward.Executor); err == nil {
		t.Fatal("original Agent reopened replacement delivery")
	}
	lookup, err := EncodePostgresReplicationBridgeRetirementRequest(delivery.Scope, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	absent, err := EncodePostgresReplicationBridgeRetirementReply(lookup, PostgresReplicationBridgeRetirementResult{})
	if err != nil || !absent.GetAbsent() {
		t.Fatalf("empty lookup did not convey absence: %v", err)
	}
	now := scope.Forward.Deadline.Add(time.Minute)
	before := &backingchange.PostgresReplicationPrivateBridgeRetirementPreflight{
		Scope: scope.Created.Scope, NetworkID: scope.Created.NetworkID, CreatedReceiptRevision: scope.CreatedRevision,
		ServingNetworksSHA256: scope.Created.ServingNetworksSHA256, ObservedAt: now,
	}
	request, err := EncodePostgresReplicationBridgeRetirementRequest(delivery.Scope, before, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := &backingchange.PostgresReplicationPrivateBridgeRetirementGrant{
		Preflight: *before, Revision: scope.CreatedRevision + 1,
		AdmittedAt: now, ExpiresAt: now.Add(backingchange.PostgresReplicationPrivateBridgeRetirementWindow),
	}
	fresh := PostgresReplicationBridgeRetirementResult{Grant: grant, Revision: grant.Revision}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(lookup, fresh); err == nil {
		t.Fatal("lookup could issue Docker removal authority")
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, fresh)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement); err != nil ||
		*got.Grant != *grant {
		t.Fatalf("fresh late admission was rejected: %v", err)
	}
	if _, err := OpenPostgresReplicationBridgeRetirementReply(reply, lookup, scope.Replacement); err == nil {
		t.Fatal("fresh grant could answer a different lookup")
	}
	grant.Replay = true
	observed := &backingchange.PostgresReplicationPrivateBridgeRetirementObservation{
		Scope: before.Scope, NetworkID: before.NetworkID, CreatedReceiptRevision: before.CreatedReceiptRevision,
		ServingNetworksSHA256: before.ServingNetworksSHA256, ObservedAt: now.Add(time.Minute),
		Removed: true, GrantRevision: grant.Revision,
	}
	report, err := EncodePostgresReplicationBridgeRetirementRequest(delivery.Scope, nil, observed)
	if err != nil {
		t.Fatal(err)
	}
	result := PostgresReplicationBridgeRetirementResult{
		Grant:       grant,
		Observation: observed,
		Revision:    grant.Revision + 1,
		Evidence:    workexecution.Input{ID: before.Scope.ID, SHA256: strings.Repeat("a", 64)},
	}
	reply, err = EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err != nil ||
		*got.Observation != *observed {
		t.Fatalf("retirement receipt could not reopen after grant expiry: %v", err)
	}
	altered := proto.CloneOf(reply)
	altered.Revision = grant.Revision
	if _, err := OpenPostgresReplicationBridgeRetirementReply(altered, report, scope.Replacement); err == nil {
		t.Fatal("grant revision could substitute for committed receipt")
	}
}

func TestPostgresReplicationBridgeRetirementRecoversUncommittedCreateReadOnly(t *testing.T) {
	scope := postgresReplicationBridgeRetirementWireFixture(t)
	created := scope.Created
	created.ObservedAt = scope.Forward.Deadline.Add(time.Minute)
	scope.Created, scope.CreatedRevision = backingchange.PostgresReplicationCreatedPrivateBridge{}, 0
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationBridgeRetirementDelivery(delivery, scope.Replacement)
	if err != nil || opened.CreatedRevision != 0 || opened.Create != scope.Create {
		t.Fatalf("reopen original Create without completed receipt: %v", err)
	}
	if _, err := EncodePostgresReplicationBridgeRetirementRequest(delivery.Scope, nil, nil); err == nil {
		t.Fatal("uncommitted Create accepted retirement authority lookup")
	}
	wrongWindow := created
	wrongWindow.CreatedAt = scope.Create.ExpiresAt
	if _, err := EncodePostgresReplicationBridgeRetirementCreatedRequest(delivery.Scope, wrongWindow); err == nil {
		t.Fatal("accepted creation outside of the original grant")
	}
	request, err := EncodePostgresReplicationBridgeRetirementCreatedRequest(delivery.Scope, created)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PostgresReplicationBridgeRetirementRoute(request); err != nil {
		t.Fatal(err)
	}
	receipt := PostgresReplicationBridgeRetirementResult{Created: &created, Revision: scope.Create.Revision + 1,
		Evidence: workexecution.Input{ID: created.Scope.ID, SHA256: strings.Repeat("a", 64)}}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, receipt)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement); err != nil ||
		got.Created == nil || *got.Created != created || got.Grant != nil {
		t.Fatalf("late observation could not reopen as exact read-only receipt: %v", err)
	}
	substituted := created
	substituted.NetworkID = strings.Repeat("f", 64)
	receipt.Created = &substituted
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, receipt); err == nil {
		t.Fatal("acknowledged a different Docker ID")
	}
	scope.Created = created
	if _, err := EncodePostgresReplicationBridgeRetirementDelivery(scope); err == nil {
		t.Fatal("accepted observed bridge without committed revision")
	}
	scope.CreatedRevision = receipt.Revision
	retire, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatalf("committed readback should open retirement delivery: %v", err)
	}
	if _, err := EncodePostgresReplicationBridgeRetirementRequest(retire.Scope, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationBridgeRetirementCreatedRequest(retire.Scope, created); err == nil {
		t.Fatal("retirement delivery accepted a new Create report")
	}
}

func TestPostgresReplicationInterruptedAttachAcknowledgmentCannotCarryRemovalGrant(t *testing.T) {
	scope := postgresReplicationBridgeRetirementWireFixture(t)
	scope.Create.Replay = true
	start := scope.Created.ObservedAt.Add(time.Second)
	attach := backingchange.PostgresReplicationPrivateBridgeGrant{
		Preflight: backingchange.PostgresReplicationPrivateBridgePreflight{
			Action:                backingchange.PostgresReplicationBridgeAttach,
			Scope:                 scope.Created.Scope,
			Source:                scope.Create.Preflight.Source,
			NetworkID:             scope.Created.NetworkID,
			CreateRevision:        scope.Create.Revision,
			ServingNetworksSHA256: scope.Created.ServingNetworksSHA256,
			ObservedAt:            start,
		},
		Revision: scope.CreatedRevision + 1, AdmittedAt: start, ExpiresAt: start.Add(time.Second), Replay: true,
	}
	scope.AttachRecovery = &PostgresReplicationBridgeAttachRecovery{Attach: attach}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	before := backingchange.PostgresReplicationPrivateBridgeRetirementPreflight{
		Scope:                  scope.Created.Scope,
		NetworkID:              scope.Created.NetworkID,
		CreatedReceiptRevision: scope.CreatedRevision,
		ServingNetworksSHA256:  scope.Created.ServingNetworksSHA256,
		ObservedAt:             scope.Forward.Deadline.Add(time.Minute),
	}
	if _, err := EncodePostgresReplicationBridgeRetirementRequest(delivery.Scope, &before, nil); err == nil {
		t.Fatal("an Attach observation delivery could request network removal")
	}
	proof := backingchange.PostgresReplicationBridgeAttachObservation{
		PostgresReplicationPrivateBridgeRetirementPreflight: before, AttachRevision: attach.Revision,
	}
	request, err := EncodePostgresReplicationBridgeAttachObservationRequest(delivery.Scope, proof)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PostgresReplicationBridgeRetirementRoute(request); err != nil {
		t.Fatal(err)
	}
	result := PostgresReplicationBridgeRetirementResult{AttachObservation: &proof, Revision: attach.Revision + 1,
		Evidence: workexecution.Input{ID: before.Scope.ID, SHA256: strings.Repeat("a", 64)}}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement)
	if err != nil || opened.AttachObservation == nil || *opened.AttachObservation != proof || opened.Grant != nil {
		t.Fatalf("did not reopen the committed Attach observation: %v", err)
	}
	altered := proto.CloneOf(reply)
	altered.Grant = []byte(`{}`)
	if _, err := OpenPostgresReplicationBridgeRetirementReply(altered, request, scope.Replacement); err == nil {
		t.Fatal("accepted removal authority on an Attach observation receipt")
	}
	if _, _, err := DecodePostgresReplicationBridgeAttachObservationRequest(request, scope.Forward.Executor); err == nil {
		t.Fatal("the original process could report a replacement observation")
	}
	verifyPostgresReplicationDetachWire(t, scope, proof, result.Revision)
	verifyPostgresReplicationSlotWire(t, scope)
}

func verifyPostgresReplicationSlotWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope) {
	t.Helper()
	attach := scope.AttachRecovery.Attach
	scope.AttachRecovery.Attached = backingchange.PostgresReplicationAttachedPrivateBridge{Created: scope.Created,
		AttachRevision: attach.Revision, SourceEndpointID: strings.Repeat("d", 64), ObservedAt: attach.AdmittedAt}
	scope.AttachRecovery.AttachedRevision = attach.Revision + 1
	intent, err := backingchange.NewPostgresReplicationSlotIntent(
		scope.Forward,
		*scope.Cutover.Pending,
		scope.Create.Preflight.Source,
		scope.Review.SlotNonce,
		scope.Review.MaximumRetainedWALBytes,
	)
	if err != nil {
		t.Fatal(err)
	}
	source := postgres16protocol.ReplicationIdentity{SystemID: "82716354", Timeline: 3, FlushLSN: "0/64"}
	createSlot := backingchange.PostgresReplicationSlotGrant{
		Preflight: backingchange.PostgresReplicationSlotPreflight{Intent: intent,
			Source: source, ObservedAt: attach.AdmittedAt, WALKeepLimit: scope.Review.MaximumRetainedWALBytes, SlotAbsent: true},
		Revision:   attach.Revision + 2,
		AdmittedAt: attach.AdmittedAt,
		Replay:     true,
	}
	scope.SlotRecovery = &backingchange.PostgresReplicationSlotRecovery{Grant: createSlot}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	observed := backingchange.PostgresReplicationSlotRecoveryObservation{
		Intent:        intent,
		GrantRevision: createSlot.Revision,
		Source:        source,
		ObservedAt:    scope.Forward.Deadline,
		Inactive:      true,
		RestartLSN:    "0/45",
		WALStatus:     "reserved",
	}
	stale := observed
	stale.ObservedAt = stale.ObservedAt.Add(-time.Nanosecond)
	if _, err := EncodePostgresReplicationSlotRecoveryObservationRequest(delivery.Scope, stale); err == nil {
		t.Fatal("accepted an interruption observation before the original attempt expired")
	}
	report, err := EncodePostgresReplicationSlotRecoveryObservationRequest(delivery.Scope, observed)
	if err != nil {
		t.Fatal(err)
	}
	proof := workexecution.Input{ID: intent.Effect.Plan.ID, SHA256: strings.Repeat("a", 64)}
	result := PostgresReplicationBridgeRetirementResult{
		SlotObservation: &observed,
		Revision:        createSlot.Revision + 1,
		Evidence:        proof,
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err != nil ||
		got.SlotObservation == nil || *got.SlotObservation != observed || got.SlotRetirementGrant != nil {
		t.Fatalf("did not reopen the committed read-only slot observation: %v", err)
	}
	verifyPostgresReplicationSlotRetirementWire(t, scope, observed, result.Revision, proof)
	verifyPostgresReplicationSeedHelperRetirementWire(t, scope, proof)
}

func verifyPostgresReplicationSeedHelperRetirementWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	proof workexecution.Input,
) {
	t.Helper()
	slot := scope.SlotRecovery
	before := slot.Grant.Preflight
	slot.ReceiptRevision = slot.Grant.Revision + 1
	slot.Receipt = backingchange.PostgresReplicationSlotReceipt{
		Intent:        before.Intent,
		GrantRevision: slot.Grant.Revision,
		Source:        before.Source,
		RestartLSN:    "0/43",
		WALKeepLimit:  before.WALKeepLimit,
		WALStatus:     "reserved",
		SafeWALBytes:  16 << 20,
		Inactive:      true,
		ObservedAt:    slot.Grant.AdmittedAt,
	}
	if _, err := EncodePostgresReplicationBridgeRetirementDelivery(scope); err == nil {
		t.Fatal("an original Slot receipt bypassed the seed-helper recovery phase")
	}
	verifyPostgresReplicationAdmittedSeedObservationWire(t, scope, proof)
	scope.SeedHelperSlotReceiptEvidence = proof
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	preflight := backingchange.PostgresReplicationSeedHelperPreflight{SlotReceiptRevision: slot.ReceiptRevision,
		ObservedAt: scope.Forward.Deadline.Add(time.Second)}
	lookup, err := EncodePostgresReplicationSeedHelperRetirementRequest(delivery.Scope, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	proposed, err := EncodePostgresReplicationSeedHelperRetirementRequest(delivery.Scope, &preflight, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationSeedHelperGrant{Preflight: preflight, Actor: scope.Replacement,
		Revision: slot.ReceiptRevision + 1, AdmittedAt: preflight.ObservedAt, ExpiresAt: preflight.ObservedAt.Add(time.Second)}
	result := PostgresReplicationBridgeRetirementResult{SeedHelperGrant: &grant, Revision: grant.Revision}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(lookup, result); err == nil {
		t.Fatal("a seed-helper lookup granted removal authority")
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(proposed, result); err != nil {
		t.Fatal(err)
	}
	retired := backingchange.PostgresReplicationSeedHelperRetired{
		GrantRevision: grant.Revision,
		Actor:         scope.Replacement,
		ObservedAt:    grant.ExpiresAt.Add(time.Second),
	}
	report, err := EncodePostgresReplicationSeedHelperRetirementRequest(delivery.Scope, nil, &retired)
	if err != nil {
		t.Fatal(err)
	}
	grant.Replay = true
	result.SeedHelperRetired, result.Revision, result.Evidence = &retired, grant.Revision+1, proof
	reply, err := EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err != nil ||
		got.SeedHelperRetired == nil || *got.SeedHelperRetired != retired || !got.SeedHelperGrant.Replay {
		t.Fatalf("the exact helper absence receipt did not reopen: %v", err)
	}
	scope.SeedHelperSlotReceiptEvidence, scope.SeedHelperRetiredRevision = workexecution.Input{}, result.Revision
	delivery, err = EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationSeedHelperRetirementRequest(delivery.Scope, nil, nil); err == nil {
		t.Fatal("subsequent slot recovery reopened helper authority")
	}
}

func verifyPostgresReplicationAdmittedSeedObservationWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	proof workexecution.Input,
) {
	t.Helper()
	stage, err := backingchange.PostgresReplicationSeedStageVolume(scope.Forward.ID)
	if err != nil {
		t.Fatal(err)
	}
	slot, tools := scope.SlotRecovery, scope.Review.SeedTools
	launch := backingchange.PostgresReplicationSeedLaunch{
		SlotReceiptEvidence: proof,
		SlotReceiptRevision: slot.ReceiptRevision,
		CandidateInput:      slot.Receipt.Intent.Effect.CandidateInput,
		CandidateVolume:     slot.Receipt.Intent.Effect.Target.VolumeID,
		HelperContainerID:   strings.Repeat("d", 64),
		HelperConfigSHA256:  strings.Repeat("e", 64),
		StageVolume:         stage,
		StageStorage: backingchange.PostgresStorageIdentity{
			Device: 51,
			Inode:  80,
		},
		ToolRepository: tools.RepositoryDigest,
		ToolImageID:    tools.ImageID,
		ObservedAt:     slot.Receipt.ObservedAt,
		CreatedOnly:    true,
	}
	scope.SeedRecovery = &PostgresReplicationSeedRecovery{Launch: launch, LaunchRevision: slot.ReceiptRevision + 1,
		LaunchRecordedAt: launch.ObservedAt, LaunchEvidence: workexecution.Input{ID: proof.ID, SHA256: strings.Repeat("b", 64)}}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationSeedHelperRetirementRequest(delivery.Scope, nil, nil); err == nil {
		t.Fatal("admitted seed could request never-started helper removal")
	}
	if _, err := EncodePostgresReplicationSlotRecoveryObservationRequest(delivery.Scope,
		backingchange.PostgresReplicationSlotRecoveryObservation{Intent: slot.Receipt.Intent, GrantRevision: slot.Grant.Revision,
			ReceiptRevision: slot.ReceiptRevision, Source: slot.Receipt.Source, Inactive: true,
			RestartLSN: slot.Receipt.RestartLSN, WALStatus: slot.Receipt.WALStatus, ObservedAt: scope.Forward.Deadline}); err == nil {
		t.Fatal("admitted seed bypassed helper observation to recover the slot")
	}
	code := 1
	observed := backingchange.PostgresReplicationSeedObservation{LaunchRevision: scope.SeedRecovery.LaunchRevision,
		State: backingchange.PostgresReplicationSeedExited, ExitCode: &code, CreatedAt: launch.ObservedAt,
		StartedAt: scope.Forward.Deadline, FinishedAt: scope.Forward.Deadline.Add(time.Second),
		ObservedAt: scope.Forward.Deadline.Add(2 * time.Second)}
	report, err := EncodePostgresReplicationSeedObservationRequest(delivery.Scope, observed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PostgresReplicationBridgeRetirementRoute(report); err != nil {
		t.Fatal(err)
	}
	result := PostgresReplicationBridgeRetirementResult{
		SeedObservation: &observed,
		Revision:        observed.LaunchRevision + 1,
		Evidence:        workexecution.Input{ID: proof.ID, SHA256: strings.Repeat("c", 64)},
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err != nil ||
		got.SeedObservation == nil || !got.SeedObservation.Equal(observed) || got.Evidence != result.Evidence {
		t.Fatalf("exact seed observation ACK did not reopen: %v", err)
	}
	if _, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Forward.Executor); err == nil {
		t.Fatal("original Agent reopened the replacement Agent observation")
	}
	reply.SeedHelperRetirementGrant = []byte("unexpected grant")
	if _, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err == nil {
		t.Fatal("seed observation ACK accepted removal authority")
	}
	verifyPostgresReplicationSeedStopWire(t, scope, observed, result.Evidence)
	verifyPostgresReplicationAdmittedSeedRemovalWire(t, scope, observed, result.Evidence)
	verifyPostgresReplicationAdmittedSeedStageWire(t, scope, result.Evidence)
	t.Run("protected source file custody", func(t *testing.T) {
		verifyPostgresReplicationProtectedSourceRecoveryWire(t, scope, observed)
	})
}

func verifyPostgresReplicationAdmittedSeedStageWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	proof workexecution.Input,
) {
	t.Helper()
	seed := *scope.SeedRecovery
	seed.StageHelperRemovedRevision, seed.StageSlotAbsenceRevision = seed.LaunchRevision+2, seed.LaunchRevision+3
	scope.SeedRecovery = &seed
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationSeedStageRetirementRequest(delivery.Scope, nil, nil); err == nil {
		t.Fatal("an admitted stage could open the empty-stage path")
	}
	lookup, err := EncodePostgresReplicationAdmittedSeedStageRequest(delivery.Scope, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(lookup, PostgresReplicationBridgeRetirementResult{}); err != nil {
		t.Fatal(err)
	}
	before := backingchange.PostgresReplicationAdmittedSeedStageObservation{
		OperationStorage: backingchange.PostgresStorageIdentity{
			Device: seed.Launch.StageStorage.Device,
			Inode:  seed.Launch.StageStorage.Inode + 1,
		},
		StageStorage: seed.Launch.StageStorage, HelperRemovedRevision: seed.StageHelperRemovedRevision,
		SlotAbsenceRevision: seed.StageSlotAbsenceRevision, ObservedAt: scope.Forward.Deadline, VolumePresent: true, Nonempty: true,
	}
	preflight, err := EncodePostgresReplicationAdmittedSeedStageRequest(delivery.Scope, &before, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationAdmittedSeedStageGrant{Observation: before, Actor: scope.Replacement,
		Revision: before.SlotAbsenceRevision + 1, AdmittedAt: before.ObservedAt, ExpiresAt: before.ObservedAt.Add(time.Second)}
	result := PostgresReplicationBridgeRetirementResult{
		AdmittedSeedStageGrant: &grant,
		Revision:               grant.Revision,
		Evidence:               proof,
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(lookup, result); err == nil {
		t.Fatal("lookup granted fresh admitted stage retirement authority")
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(preflight, result)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, preflight, scope.Replacement); err != nil ||
		got.AdmittedSeedStageGrant == nil || *got.AdmittedSeedStageGrant != grant {
		t.Fatalf("exact admitted stage grant did not reopen: %v", err)
	}
	retired := backingchange.PostgresReplicationAdmittedSeedStageRetired{GrantRevision: grant.Revision,
		Actor: scope.Replacement, ObservedAt: grant.AdmittedAt.Add(time.Second)}
	report, err := EncodePostgresReplicationAdmittedSeedStageRequest(delivery.Scope, nil, &retired)
	if err != nil {
		t.Fatal(err)
	}
	result = PostgresReplicationBridgeRetirementResult{
		AdmittedSeedStageRetired: &retired,
		Revision:                 grant.Revision + 1,
		Evidence:                 proof,
	}
	reply, err = EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err != nil ||
		got.AdmittedSeedStageRetired == nil || *got.AdmittedSeedStageRetired != retired {
		t.Fatalf("verified stage absence receipt did not reopen: %v", err)
	}
}

func verifyPostgresReplicationAdmittedSeedRemovalWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	exited backingchange.PostgresReplicationSeedObservation, proof workexecution.Input,
) {
	t.Helper()
	seed := *scope.SeedRecovery
	seed.RemovalCustodyRevision = seed.LaunchRevision + 1
	scope.SeedRecovery = &seed
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationSeedStopRequest(delivery.Scope, nil); err == nil {
		t.Fatal("removal scope reopened Stop authority")
	}
	request, err := EncodePostgresReplicationAdmittedSeedRemovalRequest(delivery.Scope, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationAdmittedSeedRemovalGrant{Observation: exited,
		CustodyRevision: seed.RemovalCustodyRevision, Actor: scope.Replacement, Revision: seed.RemovalCustodyRevision + 1,
		AdmittedAt: exited.ObservedAt, ExpiresAt: exited.ObservedAt.Add(backingchange.PostgresReplicationAdmittedSeedRemovalWindow)}
	result := PostgresReplicationBridgeRetirementResult{
		SeedRemovalGrant: &grant,
		Revision:         grant.Revision,
		Evidence:         proof,
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
	if err != nil {
		t.Fatal(err)
	}
	got, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement)
	if err != nil || got.SeedRemovalGrant == nil || !got.SeedRemovalGrant.Observation.Equal(exited) {
		t.Fatalf("exact admitted-helper removal grant did not reopen: %v", err)
	}
	removed := backingchange.PostgresReplicationAdmittedSeedRemoved{
		GrantRevision: grant.Revision,
		Actor:         scope.Replacement,
		Observation: backingchange.PostgresReplicationSeedObservation{LaunchRevision: seed.LaunchRevision,
			State: backingchange.PostgresReplicationSeedAbsent, ObservedAt: exited.ObservedAt.Add(time.Second)},
	}
	report, err := EncodePostgresReplicationAdmittedSeedRemovalRequest(delivery.Scope, &removed)
	if err != nil {
		t.Fatal(err)
	}
	result = PostgresReplicationBridgeRetirementResult{
		SeedRemoved: &removed,
		Revision:    grant.Revision + 1,
		Evidence:    proof,
	}
	reply, err = EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	got, err = OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement)
	if err != nil || got.SeedRemoved == nil || !got.SeedRemoved.Observation.Equal(removed.Observation) {
		t.Fatalf("committed helper absence did not reopen: %v", err)
	}
	removed.Observation = exited
	if _, err := EncodePostgresReplicationAdmittedSeedRemovalRequest(delivery.Scope, &removed); err == nil {
		t.Fatal("exit alone was accepted as positive helper absence")
	}
}

func verifyPostgresReplicationSeedStopWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	exited backingchange.PostgresReplicationSeedObservation, proof workexecution.Input,
) {
	t.Helper()
	seed := *scope.SeedRecovery
	seed.StopObservationRevision = seed.LaunchRevision + 1
	scope.SeedRecovery = &seed
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationSeedObservationRequest(delivery.Scope, exited); err == nil {
		t.Fatal("Stop authority admitted a fresh lifecycle observation")
	}
	request, err := EncodePostgresReplicationSeedStopRequest(delivery.Scope, nil)
	if err != nil {
		t.Fatal(err)
	}
	running := exited
	running.State, running.FinishedAt, running.ExitCode = backingchange.PostgresReplicationSeedRunning, time.Time{}, nil
	running.ObservedAt = running.StartedAt
	grant := backingchange.PostgresReplicationSeedStopGrant{
		Observation:         running,
		ObservationRevision: seed.StopObservationRevision,
		Actor:               scope.Replacement,
		Revision:            seed.StopObservationRevision + 1,
		AdmittedAt:          running.ObservedAt,
		ExpiresAt:           running.ObservedAt.Add(backingchange.PostgresReplicationSeedStopWindow),
	}
	result := PostgresReplicationBridgeRetirementResult{
		SeedStopGrant: &grant,
		Revision:      grant.Revision,
		Evidence:      proof,
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
	if err != nil {
		t.Fatal(err)
	}
	got, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement)
	if err != nil || got.SeedStopGrant == nil || *got.SeedStopGrant != grant {
		t.Fatalf("exact Stop grant did not reopen: %v", err)
	}
	stopped := backingchange.PostgresReplicationSeedStopped{
		GrantRevision: grant.Revision,
		Actor:         scope.Replacement,
		Observation:   exited,
	}
	report, err := EncodePostgresReplicationSeedStopRequest(delivery.Scope, &stopped)
	if err != nil {
		t.Fatal(err)
	}
	result = PostgresReplicationBridgeRetirementResult{
		SeedStopped: &stopped,
		Revision:    grant.Revision + 1,
		Evidence:    proof,
	}
	reply, err = EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	got, err = OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement)
	if err != nil || got.SeedStopped == nil || !got.SeedStopped.Observation.Equal(exited) {
		t.Fatalf("committed exact Stop readback did not reopen: %v", err)
	}
	reply.SeedStopGrant = []byte("unexpected Stop grant")
	if _, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err == nil {
		t.Fatal("Stop readback also conveyed mutating authority")
	}
}

func verifyPostgresReplicationSlotRetirementWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationSlotRecoveryObservation, revision int64, proof workexecution.Input,
) {
	t.Helper()
	scope.SlotRetirement = &PostgresReplicationSlotRetirementRecovery{Observed: observed, Revision: revision}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	lookup, err := EncodePostgresReplicationSlotRetirementRequest(delivery.Scope, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	before := backingchange.PostgresReplicationSlotRetirementPreflight{
		Observed:            observed,
		ObservationRevision: revision,
	}
	before.Observed.ObservedAt = observed.ObservedAt.Add(time.Second)
	request, err := EncodePostgresReplicationSlotRetirementRequest(delivery.Scope, &before, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationSlotRetirementGrant{
		Preflight:  before,
		Actor:      scope.Replacement,
		Revision:   revision + 1,
		AdmittedAt: before.Observed.ObservedAt,
		ExpiresAt:  before.Observed.ObservedAt.Add(time.Second),
	}
	result := PostgresReplicationBridgeRetirementResult{SlotRetirementGrant: &grant, Revision: grant.Revision}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(lookup, result); err == nil {
		t.Fatal("lookup granted authority to drop the physical slot")
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, result); err != nil {
		t.Fatal(err)
	}
	retired := backingchange.PostgresReplicationSlotRetired{
		Observed:      observed,
		GrantRevision: grant.Revision,
		Actor:         scope.Replacement,
	}
	retired.Observed.Absent, retired.Observed.Inactive, retired.Observed.RestartLSN, retired.Observed.WALStatus = true, false, "", ""
	retired.Observed.ObservedAt = grant.ExpiresAt.Add(time.Second)
	report, err := EncodePostgresReplicationSlotRetirementRequest(delivery.Scope, nil, &retired)
	if err != nil {
		t.Fatal(err)
	}
	grant.Replay = true
	result.SlotRetired, result.Revision, result.Evidence = &retired, grant.Revision+1, proof
	reply, err := EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err != nil ||
		got.SlotRetired == nil || *got.SlotRetired != retired || !got.SlotRetirementGrant.Replay {
		t.Fatalf("the exact positive absent receipt did not reopen: %v", err)
	}
	verifyPostgresReplicationSeedStageRetirementWire(t, scope, result.Revision, retired.Observed.ObservedAt, proof)
}

func verifyPostgresReplicationSeedStageRetirementWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	slotAbsenceRevision int64, slotAbsentAt time.Time, proof workexecution.Input,
) {
	t.Helper()
	scope.SlotRetirement, scope.SeedStageSlotAbsenceRevision = nil, slotAbsenceRevision
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationSlotRetirementRequest(delivery.Scope, nil, nil); err == nil {
		t.Fatal("seed-stage delivery reopened a slot mutation")
	}
	lookup, err := EncodePostgresReplicationSeedStageRetirementRequest(delivery.Scope, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	before := backingchange.PostgresReplicationSeedStagePreflight{
		TaskID:              scope.Forward.TaskID,
		AttemptID:           scope.Forward.ID,
		SlotAbsenceRevision: slotAbsenceRevision,
		ObservedAt:          slotAbsentAt.Add(time.Second),
		Stage: backingchange.PostgresReplicationSeedStageState{
			Operation: backingchange.PostgresStorageIdentity{Device: 1, Inode: 22},
			Payload:   backingchange.PostgresStorageIdentity{Device: 1, Inode: 23}, VolumePresent: true,
		},
	}
	stale := before
	stale.SlotAbsenceRevision--
	if _, err := EncodePostgresReplicationSeedStageRetirementRequest(delivery.Scope, &stale, nil); err == nil {
		t.Fatal("accepted the wrong slot absence revision for removing the stage")
	}
	request, err := EncodePostgresReplicationSeedStageRetirementRequest(delivery.Scope, &before, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationSeedStageGrant{
		Preflight:  before,
		Actor:      scope.Replacement,
		Revision:   slotAbsenceRevision + 1,
		AdmittedAt: before.ObservedAt,
		ExpiresAt:  before.ObservedAt.Add(time.Second),
	}
	result := PostgresReplicationBridgeRetirementResult{SeedStageGrant: &grant, Revision: grant.Revision}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(lookup, result); err == nil {
		t.Fatal("lookup granted authority to remove the stage")
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, result); err != nil {
		t.Fatal(err)
	}
	retired := backingchange.PostgresReplicationSeedStageRetired{
		GrantRevision: grant.Revision,
		Actor:         scope.Replacement,
		Observed:      before,
	}
	if _, err := EncodePostgresReplicationSeedStageRetirementRequest(delivery.Scope, nil, &retired); err == nil {
		t.Fatal("accepted a receipt with the volume and payload still present")
	}
	retired.Observed.Stage, retired.Observed.ObservedAt = backingchange.PostgresReplicationSeedStageState{}, grant.ExpiresAt.Add(
		time.Second,
	)
	report, err := EncodePostgresReplicationSeedStageRetirementRequest(delivery.Scope, nil, &retired)
	if err != nil {
		t.Fatal(err)
	}
	grant.Replay = true
	result.SeedStageRetired, result.Revision, result.Evidence = &retired, grant.Revision+1, proof
	reply, err := EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement); err != nil ||
		got.SeedStageRetired == nil || *got.SeedStageRetired != retired || !got.SeedStageGrant.Replay {
		t.Fatalf("the stage absence receipt did not reopen: %v", err)
	}
}

func verifyPostgresReplicationDetachWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	proof backingchange.PostgresReplicationBridgeAttachObservation, revision int64,
) {
	t.Helper()
	proof.SourceEndpointID = strings.Repeat("d", 64)
	scope.DetachRecovery = &PostgresReplicationBridgeDetachRecovery{Observed: proof, Revision: revision}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationBridgeAttachObservationRequest(delivery.Scope, proof); err == nil {
		t.Fatal("detach delivery allowed replacement of the prior observation")
	}
	lookup, err := EncodePostgresReplicationBridgeDetachRequest(delivery.Scope, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	before := backingchange.PostgresReplicationBridgeDetachPreflight{Observed: proof, ObservationRevision: revision,
		SourceContainerID: scope.Review.Source.Target.ContainerID}
	before.Observed.ObservedAt = before.Observed.ObservedAt.Add(time.Second)
	request, err := EncodePostgresReplicationBridgeDetachRequest(delivery.Scope, &before, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationBridgeDetachGrant{Preflight: before, Actor: scope.Replacement,
		Revision: revision + 1, AdmittedAt: before.Observed.ObservedAt, ExpiresAt: before.Observed.ObservedAt.Add(time.Second)}
	result := PostgresReplicationBridgeRetirementResult{DetachGrant: &grant, Revision: grant.Revision}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(lookup, result); err == nil {
		t.Fatal("a detach lookup could authorize a physical disconnect")
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement); err != nil ||
		opened.DetachGrant == nil || *opened.DetachGrant != grant || opened.Grant != nil {
		t.Fatalf("detach grant did not reopen under the exact request: %v", err)
	}
	grant.Replay = true
	detached := backingchange.PostgresReplicationBridgeDetached{
		Empty:         before.Observed.PostgresReplicationPrivateBridgeRetirementPreflight,
		GrantRevision: grant.Revision,
		Actor:         scope.Replacement,
	}
	detached.Empty.ObservedAt = grant.ExpiresAt.Add(time.Second)
	record, err := EncodePostgresReplicationBridgeDetachRequest(delivery.Scope, nil, &detached)
	if err != nil {
		t.Fatal(err)
	}
	result.Detached, result.Revision = &detached, grant.Revision+1
	result.Evidence = workexecution.Input{ID: detached.Empty.Scope.ID, SHA256: strings.Repeat("a", 64)}
	reply, err = EncodePostgresReplicationBridgeRetirementReply(record, result)
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenPostgresReplicationBridgeRetirementReply(reply, record, scope.Replacement); err != nil ||
		opened.Detached == nil || *opened.Detached != detached || !opened.DetachGrant.Replay {
		t.Fatalf("detach readback did not reopen as a committed receipt: %v", err)
	}
}

func postgresReplicationBridgeRetirementWireFixture(t *testing.T) PostgresReplicationBridgeRetirementScope {
	t.Helper()
	attempt, _, created, _ := postgresReplicationBridgeWireFixture()
	original := postgresFenceWireFixture(t, attempt).Original
	source, err := original.Reference(ids.New(ids.KindPlan))
	if err != nil {
		t.Fatal(err)
	}
	release, err := postgres16protocol.DecodeManagedReleaseIndex(archiveTestRelease(t))
	if err != nil {
		t.Fatal(err)
	}
	plan := backingchange.Plan{
		ID:              attempt.Input.ID,
		BackingProject:  original.Target.ProjectID,
		Environment:     original.Target.EnvironmentID,
		Service:         original.Target.ServiceID,
		Operation:       backingchange.ChangeRuntime,
		Mode:            backingchange.Direct,
		Maintenance:     true,
		PriorRuntime:    &source.Runtime,
		PriorVolume:     source.VolumeID,
		CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
		Consumers:       workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)},
	}
	attempt.Input, err = plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := (backingchange.Cutover{Plan: attempt.Input}).Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	review := PostgresRuntimeChangeReview{Source: original, SlotNonce: [16]byte{1}, MaximumRetainedWALBytes: 64 << 20,
		SeedTools: release.Images[0], Bridge: backingchange.PostgresReplicationBridgeTopology{
			Network: ids.New(ids.KindNetwork), Subnet: netip.MustParsePrefix("10.55.6.0/29"),
			Gateway: netip.MustParseAddr(
				"10.55.6.1",
			), SourceAddress: netip.MustParseAddr("10.55.6.2"), StandbyAddress: netip.MustParseAddr("10.55.6.3"),
		}}
	created.Scope, err = review.Bridge.Reference(attempt, source)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationPrivateBridgeGrant{
		Preflight: backingchange.PostgresReplicationPrivateBridgePreflight{
			Action:                backingchange.PostgresReplicationBridgeCreate,
			Scope:                 created.Scope,
			Source:                source,
			ServingNetworksSHA256: created.ServingNetworksSHA256,
			ObservedAt:            *attempt.StartedAt,
		},
		Revision: created.CreateRevision, AdmittedAt: attempt.StartedAt.Add(time.Second), ExpiresAt: attempt.Deadline,
	}
	actor := attempt.Executor
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	return PostgresReplicationBridgeRetirementScope{Forward: attempt, Replacement: actor, Plan: plan, Cutover: cutover,
		VerifyCandidateRevision: grant.Revision - 1, Review: review, Create: grant, Created: created, CreatedRevision: grant.Revision + 1}
}
