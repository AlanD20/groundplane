package pginstancebackup

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestReplicationSeedDispatchOnlyUsesTheFreshRecordedLaunch(t *testing.T) {
	tests := []struct {
		name     string
		mode     string
		starts   int
		confirms int
		success  bool
	}{
		{
			name:     "lost start reply settles only after exact readback",
			mode:     "lost-start",
			starts:   1,
			confirms: 2,
			success:  true,
		},
		{name: "lost durable grant reply does not authorize Start", mode: "lost-admission"},
		{name: "saved admission cannot start the helper", mode: "replayed-admission"},
		{name: "changed helper is rejected after admission", mode: "helper-changed"},
		{name: "unusable reservation fails before Start", mode: "lost-reservation", confirms: 1},
		{name: "resume never starts a still-created helper", mode: "resume-created"},
		{name: "resume verifies a successfully exited helper", mode: "resume-exited", confirms: 1, success: true},
		{name: "resume rejects a helper started before acknowledgment", mode: "resume-early"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request, admission := replicationSeedExecutionFixture(t)
			current := replicationSeedObservation{Launch: admission.Launch, State: CaptureUnstarted}
			starts, confirms := 0, 0
			recorded := false
			effects := replicationSeedEffects{
				inspect: func(context.Context) (replicationSeedObservation, error) {
					return current, nil
				},
				confirm: func(context.Context) error {
					confirms++
					if test.mode == "lost-reservation" {
						return errors.New("retained slot is unavailable")
					}
					return nil
				},
				start: func(context.Context) error {
					if !recorded {
						t.Fatal("seed started before acknowledgement")
					}
					starts++
					current.State, current.StartedAt = CaptureSucceeded, admission.RecordedAt.Add(time.Millisecond)
					return errors.New("docker start response lost")
				},
				wait: func(context.Context) error {
					t.Fatal("created or exited helper was waited on")
					return nil
				},
				verify: func(context.Context) (backingchange.PostgresStorageIdentity, string, error) {
					if current.State != CaptureSucceeded {
						t.Fatal("seed payload verified before successful process exit")
					}
					return backingchange.PostgresStorageIdentity{Device: 1, Inode: 80}, strings.Repeat("c", 64), nil
				},
			}
			record := func(_ context.Context, desired backingchange.PostgresReplicationSeedLaunch) (ReplicationSeedAdmission, error) {
				recorded = true
				if desired != admission.Launch {
					t.Fatal("seed checkpoint did not record the exact created-only helper")
				}
				if test.mode == "helper-changed" {
					current.Launch.HelperConfigSHA256 = strings.Repeat("f", 64)
				}
				if test.mode == "lost-admission" {
					return ReplicationSeedAdmission{}, errors.New("durable admission reply lost")
				}
				ack := admission
				ack.Replay = test.mode == "replayed-admission"
				return ack, nil
			}
			var result ReplicationSeedResult
			var err error
			if strings.HasPrefix(test.mode, "resume") {
				admission.Replay = true
				if test.mode != "resume-created" {
					current.State, current.StartedAt = CaptureSucceeded, admission.RecordedAt.Add(time.Millisecond)
				}
				if test.mode == "resume-early" {
					current.StartedAt = admission.RecordedAt.Add(-time.Millisecond)
				}
				result, err = reconcileReplicationSeed(t.Context(), request, admission, effects)
			} else {
				result, err = dispatchReplicationSeed(t.Context(), request, effects, record)
			}
			if (err == nil) != test.success || starts != test.starts || confirms != test.confirms {
				t.Fatalf(
					"seed incorrectly crossed its admission: starts=%d confirms=%d result=%+v err=%v",
					starts,
					confirms,
					result,
					err,
				)
			}
			if test.success &&
				(result.LaunchRevision != admission.Revision || result.Launch != admission.Launch || result.ManifestSHA256 != strings.Repeat("c", 64)) ||
				!test.success && result != (ReplicationSeedResult{}) {
				t.Fatalf("seed reported unproved output: %+v", result)
			}
		})
	}
}

func replicationSeedExecutionFixture(t *testing.T) (ReplicationSeedRequest, ReplicationSeedAdmission) {
	t.Helper()
	now := time.Now().UTC().Add(-time.Second)
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	attempt := workexecution.Attempt{ID: ids.New(ids.KindAttempt), StartedAt: &now, Deadline: now.Add(time.Minute)}
	stage, err := backingchange.PostgresReplicationSeedStageVolume(attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	effect := backingchange.Effect{
		CandidateInput: ref,
		Target:         backingchange.RuntimeGeneration{VolumeID: ids.New(ids.KindVolume)},
	}
	request := ReplicationSeedRequest{
		Attempt:             attempt,
		Tools:               testRelease(),
		SlotReceiptEvidence: ref,
		SlotReceiptRevision: 10,
		Source: backingchange.PostgresReplicationRuntimePin{
			Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 1},
		},
		SlotReceipt: backingchange.PostgresReplicationSlotReceipt{
			Intent: backingchange.PostgresReplicationSlotIntent{Effect: effect}, ObservedAt: now,
		},
	}
	admission := ReplicationSeedAdmission{Revision: 11, RecordedAt: now.Add(5 * time.Millisecond),
		Launch: backingchange.PostgresReplicationSeedLaunch{SlotReceiptEvidence: ref, SlotReceiptRevision: 10,
			CandidateInput: ref, CandidateVolume: effect.Target.VolumeID,
			HelperContainerID: strings.Repeat("b", 64), HelperConfigSHA256: strings.Repeat("c", 64),
			StageVolume: stage, StageStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
			ToolRepository: request.Tools.RepositoryDigest, ToolImageID: request.Tools.ImageID,
			ObservedAt: now.Add(time.Millisecond), CreatedOnly: true}}
	return request, admission
}
