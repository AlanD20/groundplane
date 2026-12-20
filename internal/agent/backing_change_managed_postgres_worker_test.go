package agent

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestManagedPostgresVerifiedReconnectReusesCandidateAndRequiresTerminalResult(t *testing.T) {
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Input:      ref,
		Deadline:   time.Now().Add(-time.Minute),
	}
	volume := ids.New(ids.KindVolume)
	dormant := executionplan.DormantBackingCandidate{
		Input: workexecution.Input{
			ID:     ids.New(ids.KindPlan),
			SHA256: strings.Repeat("b", 64),
		}, ArtifactID: ids.New(ids.KindConfig),
		ContainerID: strings.Repeat("c", 64), LocalImageID: "sha256:" + strings.Repeat("d", 64),
		ConfigSHA256: sha256.Sum256([]byte("exact candidate config")), DataVolumeID: volume,
		DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
	}
	generation, err := dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{
		Effect: backingchange.Effect{
			Plan:           ref,
			Sequence:       1,
			Step:           backingchange.VerifyCandidate,
			CandidateInput: dormant.Input,
			Target:         backingchange.RuntimeGeneration{VolumeID: volume},
		},
		Observed: generation,
		Proof:    generation.Runtime,
	}
	bound := executionplan.BoundBackingChange{Attempt: attempt, Plan: backingchange.Plan{Mode: backingchange.Managed},
		ManagedEndpoint: &backingchange.ManagedEndpointAuthority{Plan: ref}, VerifiedPostgresCandidate: &dormant,
		Cutover: backingchange.Cutover{Plan: ref, Receipts: []backingchange.Receipt{receipt}}}

	// No exchange or local Docker helper is configured. A retained receipt is
	// sufficient even when the original runtime effect window has expired.
	session := &backingChangeSession{}
	got, err := session.runManagedPostgresCandidate(t.Context(), nil, bound, attempt, nil)
	if err != nil || got.Receipt != receipt || got.Dormant != dormant {
		t.Fatalf("reconnect lost exact Managed proof: %+v, %v", got, err)
	}
	changed := bound
	changed.VerifiedPostgresCandidate = nil
	if _, err := session.runManagedPostgresCandidate(t.Context(), nil, changed, attempt, nil); err == nil {
		t.Fatal("accepted a receipt without its exact saved dormant candidate")
	}
	workers := &executionWorkers{active: map[string]activeExecution{
		attempt.WorkItemID: {
			attempt: attempt,
			backingChange: &agentpb.BackingChangeAssignment{
				ManagedEndpointAuthority: []byte("authenticated managed scope"),
			},
		},
	}}
	if err := workers.consume(executionOutput{attempt: attempt}); err == nil || len(workers.active) != 1 {
		t.Fatal("the worker treated a verified candidate as terminal completion")
	}
}
