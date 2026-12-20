package executionplan

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestStartedPostgresAssignmentFollowsOnlyTheAcceptedEnableObservation(t *testing.T) {
	fixture, plan := directPredecessorFixture(t)
	_, priorReference, err := CaptureBackingInstancePredecessor(
		ids.New(ids.KindPlan),
		environmentpath.DefaultVolumeRoot,
		fixture,
	)
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorRuntime = &priorReference
	prepared := DormantBackingCandidate{
		Input:          plan.CandidateInput,
		ArtifactID:     ids.New(ids.KindConfig),
		ContainerID:    strings.Repeat("d", 64),
		LocalImageID:   "sha256:" + strings.Repeat("a", 64),
		ConfigSHA256:   sha256.Sum256([]byte("approved")),
		DataVolumeID:   plan.CandidateVolume,
		DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume),
		DataDevice:     5,
		DataInode:      9,
	}
	observed, err := prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	reference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := plan.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	var beforeEnable backingchange.Cutover
	for _, step := range []backingchange.Step{backingchange.VerifyCandidate, backingchange.FenceOriginal,
		backingchange.VerifyFinalData, backingchange.EnableCandidate} {
		cutover, err = cutover.Begin(plan)
		if err != nil || cutover.Pending.Step != step {
			t.Fatalf("failed to grant %q: %v", step, err)
		}
		if step == backingchange.EnableCandidate {
			beforeEnable = cutover
		}
		receipt := backingchange.Receipt{Effect: *cutover.Pending, Observed: cutover.Pending.Target, Proof: reference}
		if step == backingchange.VerifyCandidate {
			receipt.Observed, receipt.Proof = observed, observed.Runtime
		}
		cutover, err = cutover.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	start := time.Date(2026, 12, 6, 20, 1, 0, 0, time.UTC)
	attempt := workexecution.Attempt{StartedAt: &start, Deadline: start.Add(time.Minute)}
	network, err := networkname.New(fixture.ConsumerNetworkID)
	if err != nil {
		t.Fatal(err)
	}
	started := StartedBackingPostgresCandidate{Prepared: prepared, StartedAt: start.Add(time.Second), Network: network,
		NetworkID: strings.Repeat("e", 64), EndpointID: strings.Repeat("f", 64), Address: "10.93.1.4"}
	prior := BackingInstancePriorProof{
		Runtime: &backingchange.DirectPredecessor{ConsumerNetworkID: fixture.ConsumerNetworkID},
	}
	wire := EncodeStartedBackingPostgresCandidate(started)
	if _, err := openStartedPostgresAssignmentCandidate(wire, 12, 0, plan, attempt, prior, nil, beforeEnable, &prepared); err == nil {
		t.Fatal("an in-flight EnableCandidate grant exposed its started observation")
	}
	if _, err := openStartedPostgresAssignmentCandidate(nil, 12, 0, plan, attempt, prior, nil, beforeEnable, &prepared); err == nil {
		t.Fatal("an in-flight EnableCandidate grant exposed its start admission revision")
	}
	if _, err := openStartedPostgresAssignmentCandidate(nil, 0, 0, plan, attempt, prior, nil, beforeEnable, &prepared); err != nil {
		t.Fatalf("an in-flight EnableCandidate grant cannot reconcile without an accepted observation: %v", err)
	}
	if actual, err := openStartedPostgresAssignmentCandidate(wire, 12, 0, plan, attempt, prior, nil, cutover, &prepared); err != nil ||
		actual == nil ||
		*actual != started {
		t.Fatalf("committed EnableCandidate did not expose its original observation: %+v, %v", actual, err)
	}
	assigned := attempt
	assigned.AssignedAt, assigned.StartedAt = start.Add(-time.Second), nil
	if actual, err := openStartedPostgresAssignmentCandidate(wire, 12, 0, plan, assigned, prior, nil, cutover, &prepared); err != nil ||
		actual == nil ||
		*actual != started {
		t.Fatalf("assignment identity lost committed EnableCandidate evidence: %+v, %v", actual, err)
	}
	assigned.AssignedAt = started.StartedAt.Add(time.Nanosecond)
	if _, err := openStartedPostgresAssignmentCandidate(wire, 12, 0, plan, assigned, prior, nil, cutover, &prepared); err == nil {
		t.Fatal("candidate start predating immutable assignment was accepted")
	}
	for _, test := range []struct {
		name   string
		mutate func(*StartedBackingPostgresCandidate)
	}{
		{"replacement container", func(observed *StartedBackingPostgresCandidate) {
			observed.Prepared.ContainerID = strings.Repeat("1", 64)
		}},
		{"wrong consumer network", func(observed *StartedBackingPostgresCandidate) {
			observed.Network = "gp_net_" + ids.New(ids.KindNetwork)
		}},
		{"started before attempt", func(observed *StartedBackingPostgresCandidate) { observed.StartedAt = start.Add(-time.Second) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := started
			test.mutate(&changed)
			if _, err := openStartedPostgresAssignmentCandidate(EncodeStartedBackingPostgresCandidate(changed), 12, 0,
				plan, attempt, prior, nil, cutover, &prepared); err == nil {
				t.Fatal("foreign started observation was accepted")
			}
		})
	}
	for _, test := range []struct {
		wire              *agentpb.BackingChangeStartedPostgresCandidate
		dispatch, pending int64
	}{{nil, 12, 0}, {wire, 0, 0}, {wire, 12, 12}} {
		if _, err := openStartedPostgresAssignmentCandidate(test.wire, test.dispatch, test.pending, plan, attempt, prior, nil, cutover, &prepared); err == nil {
			t.Fatal("committed EnableCandidate accepted missing observation or invalid dispatch revision")
		}
	}
}
