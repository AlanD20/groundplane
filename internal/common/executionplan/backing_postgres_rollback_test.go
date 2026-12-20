package executionplan

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestPostgresRollbackWireBindsTheExactAttemptFenceAndReceipts(t *testing.T) {
	t.Parallel()
	attempt, preflight, report, original := postgresRollbackWireFixture(t)
	wire, err := EncodePostgresRollbackPreflight(attempt, preflight)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := proto.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	decoded := &agentpb.BackingChangePostgresRollbackFencePreflight{}
	if err := proto.Unmarshal(encoded, decoded); err != nil {
		t.Fatal(err)
	}
	bound, observed, err := DecodePostgresRollbackPreflight(decoded, attempt.Executor)
	if err != nil || observed != preflight || !workexecution.SameAssignment(bound, attempt) || bound.StartedAt != nil {
		t.Fatalf("preflight lost its immutable scope: %#v %#v %v", bound, observed, err)
	}
	generation, err := preflight.Serving.Prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	effect := backingchange.RollbackEffect{
		Plan:     attempt.Input,
		Step:     backingchange.FenceCurrent,
		Sequence: 1,
		Target:   generation,
	}
	grant, err := EncodePostgresRollbackFenceGrant(wire, effect, report.GrantRevision, true)
	if err != nil {
		t.Fatal(err)
	}
	if revision, replay, err := OpenPostgresRollbackFenceGrant(grant, wire, effect); err != nil ||
		revision != report.GrantRevision ||
		!replay {
		t.Fatalf("grant lost its original replay authority: %d %v %v", revision, replay, err)
	}
	foreignEffect := effect
	foreignEffect.ExpectedEndpointEpoch = 1
	if _, err := EncodePostgresRollbackFenceGrant(wire, foreignEffect, report.GrantRevision, false); err == nil {
		t.Fatal("Direct rollback accepted an unexpected managed endpoint generation")
	}
	grant.Effect = append(grant.Effect, ' ')
	if _, _, err := OpenPostgresRollbackFenceGrant(grant, wire, effect); err == nil {
		t.Fatal("rollback accepted a changed grant encoding")
	}

	action := PostgresRollbackFenceAction{GrantRevision: report.GrantRevision,
		Action: agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN, Candidate: preflight.Serving}
	actionWire, err := EncodePostgresRollbackFenceAction(attempt, action)
	if err != nil {
		t.Fatal(err)
	}
	if bound, actual, err := DecodePostgresRollbackFenceAction(actionWire, attempt.Executor); err != nil ||
		actual != action ||
		!workexecution.SameAssignment(bound, attempt) {
		t.Fatalf("action did not preserve the exact candidate and grant: %#v %v", actual, err)
	}
	actionAck, err := EncodePostgresRollbackFenceActionAck(actionWire, action.GrantRevision+1, true)
	if err != nil {
		t.Fatal(err)
	}
	if revision, replay, err := OpenPostgresRollbackFenceActionAck(actionAck, actionWire); err != nil ||
		revision != action.GrantRevision+1 ||
		!replay {
		t.Fatalf("action did not replay the same revision: %d %v %v", revision, replay, err)
	}
	actionAck.Admitted.Candidate.Address = "10.0.4.99"
	if _, _, err := OpenPostgresRollbackFenceActionAck(actionAck, actionWire); err == nil {
		t.Fatal("changed candidate echo acknowledged a different action")
	}

	fenceWire, err := EncodePostgresRollbackFenceReport(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	if _, actual, err := DecodePostgresRollbackFenceReport(fenceWire, attempt.Executor); err != nil ||
		actual != report {
		t.Fatalf("fence lost its original and candidate evidence: %#v %v", actual, err)
	}
	proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)}
	fenceAck, err := EncodePostgresRollbackFenceReceiptAck(fenceWire, original.FenceRevision, proof, report.ObservedAt)
	if err != nil {
		t.Fatal(err)
	}
	if actual, revision, recordedAt, err := OpenPostgresRollbackFenceReceiptAck(fenceAck, fenceWire); err != nil ||
		actual != proof || revision != original.FenceRevision || !recordedAt.Equal(report.ObservedAt) {
		t.Fatalf("fence acknowledgement lost its committed evidence: %#v %d %v", actual, revision, err)
	}
	originalWire, err := EncodePostgresRollbackOriginalReport(attempt, original)
	if err != nil {
		t.Fatal(err)
	}
	if _, actual, err := DecodePostgresRollbackOriginalReport(originalWire, attempt.Executor); err != nil ||
		actual != original {
		t.Fatalf("original verification lost the reviewed image or artifact: %#v %v", actual, err)
	}
	originalAck, err := EncodePostgresRollbackOriginalAck(originalWire, original.FenceRevision+1, proof)
	if err != nil {
		t.Fatal(err)
	}
	if actual, revision, err := OpenPostgresRollbackOriginalAck(originalAck, originalWire); err != nil ||
		actual != proof || revision != original.FenceRevision+1 {
		t.Fatalf("original acknowledgement lost its committed evidence: %#v %d %v", actual, revision, err)
	}
	originalAck.ProofId = ids.New(ids.KindPlan)
	if _, _, err := OpenPostgresRollbackOriginalAck(originalAck, originalWire); err == nil {
		t.Fatal("original verification accepted proof from a different rollback plan")
	}
}

func TestPostgresRollbackWireRejectsMissingOrUnsafeFenceEvidence(t *testing.T) {
	t.Parallel()
	attempt, preflight, report, original := postgresRollbackWireFixture(t)
	wire, err := EncodePostgresRollbackFenceReport(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []struct {
		name   string
		mutate func(*agentpb.BackingChangePostgresRollbackFenceReport)
	}{
		{"missing exit code", func(w *agentpb.BackingChangePostgresRollbackFenceReport) { w.Candidate.ExitCode = nil }},
		{"unconfirmed restart disable", func(w *agentpb.BackingChangePostgresRollbackFenceReport) { w.Candidate.RestartDisabled = false }},
		{"shared predecessor inode", func(w *agentpb.BackingChangePostgresRollbackFenceReport) {
			w.Candidate.DataInode = w.Original.DataInode
		}},
		{"missing observation time", func(w *agentpb.BackingChangePostgresRollbackFenceReport) { w.ObservedAtUnixNano = 0 }},
		{"stale grant", func(w *agentpb.BackingChangePostgresRollbackFenceReport) { w.GrantRevision = -1 }},
		{"unknown nested field", func(w *agentpb.BackingChangePostgresRollbackFenceReport) {
			w.Candidate.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
		}},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			changed := proto.CloneOf(wire)
			invalid.mutate(changed)
			if _, _, err := DecodePostgresRollbackFenceReport(changed, attempt.Executor); err == nil {
				t.Fatal("unsafe fence observation decoded successfully")
			}
		})
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := DecodePostgresRollbackFenceReport(wire, foreign); err == nil {
		t.Fatal("fence observation accepted from another Agent generation")
	}
	preflight.ObservedAt = time.Date(2600, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := EncodePostgresRollbackPreflight(attempt, preflight); err == nil {
		t.Fatal("unrepresentable observation was truncated to nanoseconds")
	}
	original.OriginalArtifactSHA256 = strings.Repeat("A", 64)
	if _, err := EncodePostgresRollbackOriginalReport(attempt, original); err == nil {
		t.Fatal("malformed original artifact digest was encoded")
	}
}

func postgresRollbackWireFixture(
	t *testing.T,
) (workexecution.Attempt, PostgresRollbackPreflight, PostgresRollbackFenceReport, PostgresRollbackOriginalReport) {
	t.Helper()
	at := time.Date(2026, 12, 6, 22, 14, 0, 0, time.UTC)
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem), Number: 1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction: workexecution.Forward, Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		AssignedAt: at.Add(-time.Second), StartedAt: &at, Deadline: at.Add(time.Minute),
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	volume := ids.New(ids.KindVolume)
	prepared := DormantBackingCandidate{Input: attempt.Input, ArtifactID: ids.New(ids.KindConfig),
		ContainerID: strings.Repeat("b", 64), LocalImageID: "sha256:" + strings.Repeat("c", 64),
		ConfigSHA256: sha256.Sum256([]byte("dormant runtime")), DataVolumeID: volume,
		DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 5, DataInode: 9}
	serving := StartedBackingPostgresCandidate{Prepared: prepared, StartedAt: at.Add(-time.Minute), Network: network,
		NetworkID: strings.Repeat("c", 64), EndpointID: strings.Repeat("d", 64), Address: "10.0.4.3"}
	original := PostgresRollbackFencedRuntime{ContainerID: strings.Repeat("e", 64),
		StartedAt: at.Add(-3 * time.Minute), FinishedAt: at.Add(-2 * time.Minute),
		Storage: backingchange.PostgresStorageIdentity{Device: 5, Inode: 8}}
	candidate := PostgresRollbackFencedRuntime{ContainerID: prepared.ContainerID,
		StartedAt: serving.StartedAt, FinishedAt: at.Add(3 * time.Second),
		Storage: backingchange.PostgresStorageIdentity{Device: prepared.DataDevice, Inode: prepared.DataInode}}
	return attempt, PostgresRollbackPreflight{Original: original, Serving: serving, ObservedAt: at.Add(time.Second)},
		PostgresRollbackFenceReport{
			GrantRevision: 11,
			Original:      original,
			Candidate:     candidate,
			ObservedAt:    at.Add(4 * time.Second),
		},
		PostgresRollbackOriginalReport{
			FenceRevision:          14,
			Original:               original,
			Candidate:              candidate,
			ObservedAt:             at.Add(5 * time.Second),
			OriginalImageID:        "sha256:" + strings.Repeat("a", 64),
			OriginalArtifactSHA256: strings.Repeat("f", 64),
		}
}
