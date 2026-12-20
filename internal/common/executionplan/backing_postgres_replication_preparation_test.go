package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationPreparationWireBindsFreshAndLookupEffects(t *testing.T) {
	attempt, scope, _, _ := postgresReplicationBridgeWireFixture()
	ref := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}
	effect := backingchange.Effect{
		Plan:           attempt.Input,
		Step:           backingchange.VerifyCandidate,
		Sequence:       1,
		CandidateInput: ref,
		Target:         backingchange.RuntimeGeneration{VolumeID: ids.New(ids.KindVolume)},
	}
	intent, err := backingchange.NewPostgresReplicationSlotIntent(attempt, effect, scope.Source, [16]byte{1}, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	now := attempt.StartedAt.Add(time.Second)
	lineage := postgres16protocol.ReplicationIdentity{
		SystemID: "7512345678901234567",
		Timeline: 1,
		FlushLSN: "0/2010000",
	}
	policy := backingchange.PostgresReplicationWALPolicyPreflight{Intent: intent, Source: lineage, CurrentLimit: -1,
		ProposedLimit: 64 << 20, PriorAutoSHA256: strings.Repeat("1", 64), NextAutoSHA256: strings.Repeat("2", 64),
		ObservedAt: now, ConfigLoadedAt: now.Add(-time.Second)}
	walGrant := backingchange.PostgresReplicationWALInstallGrant{
		Policy:                  policy,
		Actor:                   attempt.Executor,
		VerifyCandidateRevision: 10,
		Revision:                11,
		AdmittedAt:              now,
		ExpiresAt:               now.Add(2 * time.Second),
	}
	walInstalled := backingchange.PostgresReplicationWALInstalled{
		GrantRevision:    walGrant.Revision,
		PriorFile:        backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		ActiveFile:       backingchange.PostgresStorageIdentity{Device: 1, Inode: 3},
		ActiveAutoSHA256: policy.NextAutoSHA256,
		Source:           lineage,
		WALKeepLimit:     policy.ProposedLimit,
		ConfigLoadedAt:   now.Add(time.Second),
		ObservedAt:       now.Add(time.Second),
	}
	preflight := backingchange.PostgresReplicationSlotPreflight{Intent: intent, Source: lineage,
		WALKeepLimit: 64 << 20, SlotAbsent: true, ObservedAt: now}
	grant := backingchange.PostgresReplicationSlotGrant{Preflight: preflight, Revision: 12, AdmittedAt: now}
	receipt := backingchange.PostgresReplicationSlotReceipt{
		Intent:        intent,
		GrantRevision: grant.Revision,
		Source:        lineage,
		RestartLSN:    "0/2000000",
		WALKeepLimit:  preflight.WALKeepLimit,
		WALStatus:     "reserved",
		SafeWALBytes:  64 << 20,
		Inactive:      true,
		ObservedAt:    now.Add(time.Second),
	}
	stage, err := backingchange.PostgresReplicationSeedStageVolume(attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	launch := backingchange.PostgresReplicationSeedLaunch{SlotReceiptEvidence: ref, SlotReceiptRevision: 13,
		CandidateInput: ref, CandidateVolume: effect.Target.VolumeID, HelperContainerID: strings.Repeat("b", 64), HelperConfigSHA256: strings.Repeat("c", 64),
		StageVolume: stage, StageStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		ToolRepository: "registry.example.test/postgres-tools@sha256:" + strings.Repeat("d", 64),
		ToolImageID:    "sha256:" + strings.Repeat("e", 64), CreatedOnly: true, ObservedAt: now.Add(2 * time.Second)}
	for _, trial := range []struct {
		name    string
		request PostgresReplicationPreparationRequest
		reply   PostgresReplicationPreparationReply
	}{
		{name: "admit exact WAL installation", request: PostgresReplicationPreparationRequest{Action: AdmitPostgresReplicationWALPolicy, WALPolicy: &policy},
			reply: PostgresReplicationPreparationReply{Revision: 11, RecordedAt: now, WALGrant: &walGrant, Evidence: ref}},
		{name: "reopen WAL grant for readback", request: PostgresReplicationPreparationRequest{Action: LookupPostgresReplicationWALGrant},
			reply: PostgresReplicationPreparationReply{Revision: 11, RecordedAt: now, WALGrant: &walGrant, Evidence: ref, Replay: true}},
		{name: "record observed WAL installation", request: PostgresReplicationPreparationRequest{Action: RecordPostgresReplicationWALPolicy, WALInstalled: &walInstalled},
			reply: PostgresReplicationPreparationReply{Revision: 12, RecordedAt: walInstalled.ObservedAt, WALInstalled: &walInstalled, Evidence: ref}},
		{name: "admit slot", request: PostgresReplicationPreparationRequest{Action: AdmitPostgresReplicationSlot, SlotPreflight: &preflight},
			reply: PostgresReplicationPreparationReply{Revision: 12, RecordedAt: now, SlotGrant: &grant}},
		{name: "lookup slot grant", request: PostgresReplicationPreparationRequest{Action: LookupPostgresReplicationSlotGrant},
			reply: PostgresReplicationPreparationReply{Revision: 12, RecordedAt: now, SlotGrant: &grant, Replay: true}},
		{name: "record slot", request: PostgresReplicationPreparationRequest{Action: RecordPostgresReplicationSlot,
			SlotGrantRevision: 12, SlotReceipt: &receipt},
			reply: PostgresReplicationPreparationReply{Revision: 13, RecordedAt: receipt.ObservedAt, Evidence: ref, SlotReceipt: &receipt}},
		{name: "lookup slot receipt", request: PostgresReplicationPreparationRequest{Action: LookupPostgresReplicationSlotReceipt, SlotGrantRevision: 12},
			reply: PostgresReplicationPreparationReply{Revision: 13, RecordedAt: receipt.ObservedAt, Evidence: ref, SlotReceipt: &receipt, Replay: true}},
		{name: "admit seed", request: PostgresReplicationPreparationRequest{Action: AdmitPostgresReplicationSeedLaunch, SlotReceiptRevision: 13,
			SlotReceiptEvidence: ref, SeedLaunch: &launch},
			reply: PostgresReplicationPreparationReply{Revision: 14, RecordedAt: launch.ObservedAt, SeedLaunch: &launch}},
		{name: "lookup seed", request: PostgresReplicationPreparationRequest{Action: LookupPostgresReplicationSeedLaunch, SlotReceiptRevision: 13,
			SlotReceiptEvidence: ref},
			reply: PostgresReplicationPreparationReply{Revision: 14, RecordedAt: launch.ObservedAt, SeedLaunch: &launch, Replay: true}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			request, reply := trial.request, trial.reply
			request.VerifyCandidateRevision, request.Intent = 10, intent
			if reply.SlotGrant != nil {
				copy := *reply.SlotGrant
				copy.Replay = reply.Replay
				reply.SlotGrant = &copy
			}
			if reply.WALGrant != nil {
				copy := *reply.WALGrant
				copy.Replay = reply.Replay
				reply.WALGrant = &copy
			}
			wire, err := EncodePostgresReplicationPreparationRequest(attempt, request)
			if err != nil {
				t.Fatal(err)
			}
			back, err := EncodePostgresReplicationPreparationReply(wire, attempt.Executor, reply)
			if err != nil {
				t.Fatal(err)
			}
			opened, err := OpenPostgresReplicationPreparationReply(back, wire, attempt.Executor)
			expectedRoute, _ := PostgresReplicationPreparationRequestRoute(wire)
			route, routeErr := PostgresReplicationPreparationReplyRoute(back)
			if err != nil || opened.Revision != reply.Revision || opened.Replay != reply.Replay || routeErr != nil ||
				route != expectedRoute {
				t.Fatalf("wrong preparation acknowledgment: %+v %v %v", opened, err, routeErr)
			}
			changed := proto.CloneOf(wire)
			changed.VerifyCandidateRevision++
			if _, err := OpenPostgresReplicationPreparationReply(back, changed, attempt.Executor); err == nil {
				t.Fatal("reply matched a different parent revision")
			}
			otherGeneration := attempt.Executor
			otherGeneration.Generation++
			if _, _, err := DecodePostgresReplicationPreparationRequest(wire, otherGeneration); err == nil {
				t.Fatal("request accepted from a different Agent generation")
			}
			if reply.Replay {
				noReplay := proto.CloneOf(back)
				noReplay.Replay = false
				if _, err := OpenPostgresReplicationPreparationReply(noReplay, wire, attempt.Executor); err == nil {
					t.Fatal("lookup reply granted a new effect")
				}
			}
			if reply.SeedLaunch != nil {
				bad := proto.CloneOf(back)
				bad.Result = &agentpb.BackingChangePostgresReplicationPreparationReply_SeedLaunch{
					SeedLaunch: append(bad.GetSeedLaunch(), '\n')}
				if _, err := OpenPostgresReplicationPreparationReply(bad, wire, attempt.Executor); err == nil {
					t.Fatal("noncanonical seed launch accepted")
				}
			}
		})
	}
}
