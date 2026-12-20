package backingservices

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	services "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"google.golang.org/protobuf/proto"
)

func TestMySQLRestoreAppliedSelectionRequiresCommittedServingWitnessAndReviewedRuntime(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "mysql")
	fixture.selection.Consumers = nil
	owner, err := NewInstanceRestoreReviewService(fixture, fixture.reviewRuntime, fixture.reviewMySQLTool)
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.ConfigureMySQLServingRootReview(fixture.reviewMySQLServingRoot); err != nil {
		t.Fatal(err)
	}
	review, err := owner.Review(
		t.Context(),
		InstanceRestoreReviewRequest{BackingProjectID: fixture.selection.Owner.ProjectID,
			RecoveryPointID: fixture.selection.Point.Record.ID, UsesOldIdentity: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(review.Runtime, review.Plan)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.GetCompose())
	if err != nil {
		t.Fatal(err)
	}
	plan := review.Plan
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	finished := at.Add(3 * time.Second)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     fixture.predecessor.HostID,
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Input:      review.Approval,
		AssignedAt: at,
		Deadline:   at.Add(time.Minute),
		StartedAt:  &at,
		FinishedAt: &finished,
		Outcome:    workexecution.Succeeded,
	}
	candidate := executionplan.DormantBackingCandidate{
		Input:      plan.CandidateInput,
		ArtifactID: runtime.GetCompose().GetArtifactId(),
		ContainerID: strings.Repeat(
			"3",
			64,
		),
		LocalImageID:   fixture.profile.LocalImageID,
		ConfigSHA256:   sha256.Sum256(artifact),
		DataVolumeID:   plan.CandidateVolume,
		DataDockerName: runtime.GetCompose().GetVolumes()[0].GetDockerName(),
		DataDevice:     1,
		DataInode:      2,
	}
	progress, witness := mySQLTestAppliedProgress(t, plan, attempt, candidate)
	result := progress.Receipts[5].Proof
	attempt.Result = &result
	digest := sha256.Sum256(artifact)
	receipt := environmentprojection.BackingRuntimeReceipt{
		ServiceID: plan.Service, Adapter: "mysql", ArtifactSHA256: hex.EncodeToString(digest[:]),
		LocalImageID: fixture.profile.LocalImageID, Attempt: attempt, AcknowledgedAt: finished, RenderGeneration: runtime.GetRenderGeneration(),
		Checkpoint: workexecution.Checkpoint{
			AttemptID:  attempt.ID,
			Sequence:   12,
			RecordedAt: at.Add(2 * time.Second),
			Evidence:   result,
		},
		MySQLRestore: &environmentprojection.BackingMySQLRestoreRuntimeReceipt{
			Plan: plan, Cutover: progress, Witness: witness, Runtime: review.Runtime, Candidate: candidate},
	}
	projection := environmentprojection.EnvironmentComposeProjection{EnvironmentID: plan.Environment,
		RenderGeneration: runtime.GetRenderGeneration(), ComposeArtifact: artifact, BackingRuntime: &receipt,
		DesiredServices: []services.EnvironmentServiceProjection{
			{EnvironmentID: plan.Environment, Desired: fixture.profile.Service,
				BackingNetworkID: fixture.selection.Owner.BackingNetworkID},
		},
	}
	selected, service, err := environmentprojection.SelectBackingRuntime(projection, plan.Service)
	if err != nil || !proto.Equal(selected, runtime.GetCompose()) ||
		service.GetImageReference() != runtime.GetCompose().GetServices()[0].GetImageReference() {
		t.Fatalf("published runtime did not select the reviewed MySQL artifact: %v", err)
	}
	for _, mutate := range []func(*environmentprojection.BackingMySQLRestoreRuntimeReceipt){
		func(value *environmentprojection.BackingMySQLRestoreRuntimeReceipt) {
			value.Witness.Request.ServerVersion = "8.4.99"
		},
		func(value *environmentprojection.BackingMySQLRestoreRuntimeReceipt) {
			value.Runtime[len(value.Runtime)-1] ^= 1
		},
		func(value *environmentprojection.BackingMySQLRestoreRuntimeReceipt) {
			value.Cutover.Receipts = value.Cutover.Receipts[:5]
		},
		func(value *environmentprojection.BackingMySQLRestoreRuntimeReceipt) {
			value.Candidate.ContainerID = strings.Repeat("9", 64)
		},
	} {
		changed := environmentprojection.CloneEnvironmentComposeProjection(projection)
		mutate(changed.BackingRuntime.MySQLRestore)
		if _, _, err := environmentprojection.SelectBackingRuntime(changed, plan.Service); err == nil {
			t.Fatal("applied runtime accepted a changed witness, review, or progress")
		}
	}
	if _, _, err := environmentprojection.SelectBackingRuntime(projection, plan.Service); err != nil {
		t.Fatalf("copying the projection changed the retained witness or reviewed runtime: %v", err)
	}
}

func mySQLTestAppliedProgress(
	t *testing.T,
	plan backingchange.Plan,
	attempt workexecution.Attempt,
	candidate executionplan.DormantBackingCandidate,
) (backingchange.Cutover, environmentprojection.BackingMySQLRestoreWitness) {
	t.Helper()
	progress := backingchange.Cutover{Plan: attempt.Input}
	var witness environmentprojection.BackingMySQLRestoreWitness
	generation, err := candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	for index := range 6 {
		pending, err := progress.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		effect := *pending.Pending
		receipt := backingchange.Receipt{
			Effect:   effect,
			Observed: effect.Target,
			Proof:    workexecution.Input{ID: plan.ID, SHA256: strings.Repeat("a", 64)},
		}
		if index == 0 {
			receipt.Observed, receipt.Proof = generation, generation.Runtime
		}
		if effect.Step == backingchange.VerifyServing {
			witness = environmentprojection.BackingMySQLRestoreWitness{
				Attempt: environmentprojection.BackingMySQLRestoreAttempt{
					TaskID:    attempt.TaskID,
					WorkID:    attempt.WorkItemID,
					AttemptID: attempt.ID,
					Executor:  attempt.Executor,
				},
				Request: environmentprojection.BackingMySQLServingRequest{
					Grant:         effect,
					GrantRevision: 42,
					ObservedAt:    attempt.AssignedAt.Add(time.Second),
					ServerVersion: "8.4.4",
					ServerUUID:    "e8c58501-4cd7-11ee-8179-00155d0e0025",
					Source:        *plan.RestoreArtifact,
					Consumers:     plan.Consumers,
				},
			}
			encoded, err := recordcodec.Encode(environmentprojection.BackingMySQLRestoreWitnessKind, witness)
			if err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(encoded)
			receipt.Proof.SHA256 = hex.EncodeToString(sum[:])
		}
		progress, err = pending.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	return progress, witness
}
