package composehelper

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresNativeReplicationSlotHonorsOneTimeWriteAuthority(t *testing.T) {
	tests := []struct {
		name       string
		mode       string
		creates    int
		admissions int
		success    bool
	}{
		{
			name:       "lost create response is settled by readback",
			mode:       "lost-response",
			creates:    1,
			admissions: 1,
			success:    true,
		},
		{name: "replay observes an admitted slot without creating", mode: "replay", success: true},
		{name: "replay with absent slot never retries the write", mode: "missing-replay"},
		{name: "replay on a new timeline never adopts the slot", mode: "foreign-replay"},
		{name: "unusable retained WAL cannot settle", mode: "lost-wal"},
		{name: "fresh request refuses a preexisting slot", mode: "preexisting"},
		{name: "unlimited WAL retention refuses preparation", mode: "unlimited"},
		{name: "slot appears between admission and dispatch", mode: "conflicted", admissions: 1},
		{name: "fresh path cannot dispatch a replayed grant", mode: "replay-response", admissions: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			attempt, intent, preflight := postgresReplicationSlotFixture()
			grant := PostgresReplicationSlotGrant{
				Preflight:  preflight,
				Revision:   17,
				AdmittedAt: preflight.ObservedAt.Add(time.Millisecond),
			}
			slot := &postgresReplicationPhysicalSlot{
				Name:        intent.Slot,
				RestartLSN:  "0/45",
				WALStatus:   "reserved",
				SafeWALSize: 400 * 1024 * 1024,
			}
			observed := postgresReplicationSlotObservation{
				Source:       preflight.Source,
				WALKeepLimit: preflight.WALKeepLimit,
			}
			creates, admissions, reads := 0, 0, 0
			effects := postgresReplicationSlotEffects{
				inspect: func(context.Context) (postgresReplicationSlotObservation, error) {
					reads++
					readback := observed
					readback.ObservedAt = preflight.ObservedAt.Add(time.Duration(reads-1) * 2 * time.Millisecond)
					if grant.Replay {
						readback.ObservedAt = grant.AdmittedAt.Add(time.Millisecond)
					}
					if test.mode == "conflicted" && reads == 2 {
						readback.Slot = slot
					}
					return readback, nil
				},
				create: func(context.Context) error {
					creates++
					observed.Slot = slot
					return errors.New("psql response was lost")
				},
			}
			admit := func(_ context.Context, requested PostgresReplicationSlotPreflight) (PostgresReplicationSlotGrant, error) {
				admissions++
				if requested != preflight {
					t.Fatal("slot admission lost the exact source and positively absent slot")
				}
				reply := grant
				reply.Replay = test.mode == "replay-response"
				return reply, nil
			}
			replay := false
			switch test.mode {
			case "preexisting", "replay", "foreign-replay", "lost-wal":
				observed.Slot = slot
				replay = test.mode != "preexisting"
			case "missing-replay":
				replay = true
			case "unlimited":
				observed.WALKeepLimit = -1
			}
			if test.mode == "foreign-replay" {
				observed.Source.Timeline++
			}
			if test.mode == "lost-wal" {
				slot.WALStatus = "lost"
			}
			var proof PostgresReplicationSlotReceipt
			var err error
			if replay {
				grant.Replay = true
				proof, err = reconcilePostgresReplicationSlot(t.Context(), attempt, intent, grant, effects)
			} else {
				proof, err = preparePostgresReplicationSlot(t.Context(), attempt, intent, admit, effects)
			}
			if (err == nil) != test.success || creates != test.creates || admissions != test.admissions {
				t.Fatalf(
					"slot authority was repeated or bypassed: creates=%d admissions=%d err=%v",
					creates,
					admissions,
					err,
				)
			}
			if test.success &&
				(proof.GrantRevision != grant.Revision || proof.Intent != intent || proof.RestartLSN != slot.RestartLSN) ||
				!test.success && proof != (PostgresReplicationSlotReceipt{}) {
				t.Fatalf("slot returned unproved evidence: %+v", proof)
			}
		})
	}
}

func postgresReplicationSlotFixture() (workexecution.Attempt, PostgresReplicationSlotIntent, PostgresReplicationSlotPreflight) {
	now := time.Now().UTC().Add(-time.Second)
	attempt := workexecution.Attempt{StartedAt: &now, Deadline: now.Add(time.Minute)}
	intent := PostgresReplicationSlotIntent{TaskID: "one task", AttemptID: "one attempt", Slot: "gp_r_fixed",
		MaximumRetainedWALBytes: 512 * 1024 * 1024}
	preflight := PostgresReplicationSlotPreflight{
		Intent:       intent,
		ObservedAt:   now,
		WALKeepLimit: 512 * 1024 * 1024,
		SlotAbsent:   true,
		Source:       postgres16protocol.ReplicationIdentity{SystemID: "82716354", Timeline: 3, FlushLSN: "0/64"},
	}
	return attempt, intent, preflight
}
