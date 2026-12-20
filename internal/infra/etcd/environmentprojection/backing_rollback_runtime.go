package environmentprojection

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BackingRollbackRuntimeReceipt keeps the original Docker configuration
// identity separate from the newly verified rollback incarnation.
type BackingRollbackRuntimeReceipt struct {
	TaskCreatedAt       time.Time                             `json:"task_created_at"`
	ForwardPlan         change.Plan                           `json:"forward_plan"`
	ForwardProgress     change.Cutover                        `json:"forward_progress"`
	Plan                change.RollbackPlan                   `json:"plan"`
	Progress            change.RollbackCutover                `json:"progress"`
	Original            change.DirectPredecessor              `json:"original"`
	OriginalReplication *change.PostgresReplicationRuntimePin `json:"original_replication,omitempty"`
	Witness             BackingPostgresRollbackWitness        `json:"witness"`
}

func NewBackingPostgresRollbackReceipt(retainedArtifact []byte, managedReleaseSHA256 string,
	terminal workexecution.Attempt, checkpoint workexecution.Checkpoint, proof BackingRollbackRuntimeReceipt,
) (*BackingRuntimeReceipt, error) {
	if terminal.FinishedAt == nil {
		return nil, invalidBackingRuntime()
	}
	source := BackingRuntimeReceipt{
		ServiceID: proof.ForwardPlan.Service, Adapter: "postgres", ArtifactSHA256: proof.Original.AppliedArtifactSHA256,
		LocalImageID: proof.Original.Target.ImageID, ManagedReleaseSHA256: managedReleaseSHA256,
		Attempt: terminal, Checkpoint: checkpoint, RenderGeneration: proof.Original.Target.RenderGeneration,
		AcknowledgedAt: *terminal.FinishedAt, Rollback: &proof,
	}
	if _, _, err := SelectBackingRollbackRuntime(source, retainedArtifact); err != nil {
		return nil, err
	}
	return CloneBackingRuntimeReceipt(&source), nil
}

// SelectBackingRollbackRuntime independently opens the retained artifact with
// its old render labels and verifies the new, completed native serving proof.
func SelectBackingRollbackRuntime(
	source BackingRuntimeReceipt,
	encodedArtifact []byte,
) (*agentpb.ComposeArtifact, *agentpb.ComposeService, error) {
	proof, attempt, checkpoint := source.Rollback, source.Attempt, source.Checkpoint
	if proof == nil || backingRuntimeKinds(source) != 1 || source.Adapter != "postgres" ||
		!recordcodec.ValidSHA256(source.ManagedReleaseSHA256) || attempt.Validate() != nil ||
		attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil || attempt.FinishedAt == nil || attempt.Result == nil || attempt.Outcome != workexecution.Succeeded ||
		!attempt.FinishedAt.Equal(source.AcknowledgedAt) || !validRollbackWitnessTime(proof.TaskCreatedAt) ||
		proof.TaskCreatedAt.After(
			attempt.AssignedAt,
		) || checkpoint.AttemptID != attempt.ID || checkpoint.Sequence != 6 ||
		checkpoint.StageID != ids.DeriveAt(
			ids.KindStep,
			proof.TaskCreatedAt,
			attempt.TaskID,
			"backing-rollback/"+string(change.VerifyOriginalServing),
		) ||
		checkpoint.RecordedAt.Before(*attempt.StartedAt) || checkpoint.RecordedAt.After(source.AcknowledgedAt) {
		return nil, nil, invalidBackingRuntime()
	}
	forward, progress, original := proof.ForwardPlan, proof.Progress, proof.Original
	if !change.IsPostgresRollbackSourceOperation(forward.Operation) || forward.Mode != change.Direct ||
		forward.PriorRuntime == nil ||
		source.ServiceID != forward.Service ||
		source.RenderGeneration != original.Target.RenderGeneration ||
		source.LocalImageID != original.Target.ImageID ||
		source.ArtifactSHA256 != original.AppliedArtifactSHA256 ||
		original.HostID != attempt.Executor.HostID ||
		original.Target.Engine != change.Postgres ||
		len(proof.ForwardProgress.Receipts) != 6 ||
		proof.ForwardProgress.Pending != nil ||
		proof.Plan.ValidateForward(forward, proof.ForwardProgress) != nil ||
		progress.Plan != attempt.Input ||
		progress.Validate(proof.Plan) != nil ||
		progress.Pending != nil ||
		len(progress.Receipts) != 5 {
		return nil, nil, invalidBackingRuntime()
	}
	if err := validatePublishedRollbackWitness(source, *proof); err != nil {
		return nil, nil, err
	}
	artifact, err := openRetainedRollbackArtifact(encodedArtifact, forward, original, proof.OriginalReplication)
	if err != nil {
		return nil, nil, err
	}
	return artifact, artifact.GetServices()[0], nil
}

func validatePublishedRollbackWitness(source BackingRuntimeReceipt, proof BackingRollbackRuntimeReceipt) error {
	witness, original := proof.Witness, proof.Original
	request, attempt := witness.Request, source.Attempt
	started := request.Original
	network, err := networkname.New(original.ConsumerNetworkID)
	owner := BackingPostgresRollbackAttempt{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
	if err != nil || witness.Attempt != owner || started.ContainerID != original.Target.ContainerID ||
		started.LocalImageID != original.Target.ImageID || started.ArtifactSHA256 != original.AppliedArtifactSHA256 ||
		!started.StartedAt.After(original.Target.StartedAt) || !started.StartedAt.After(*attempt.StartedAt) ||
		request.NetworkName != network || request.StableAlias != backingendpoint.New(source.ServiceID) ||
		!request.ObservedAt.Before(attempt.Deadline) || !witness.RecordedAt.Equal(source.Checkpoint.RecordedAt) {
		return invalidBackingRuntime()
	}
	endpoint, serving := proof.Progress.Receipts[3], proof.Progress.Receipts[4]
	endpointBytes, err := EncodeBackingPostgresRollbackEndpoint(witness)
	if err != nil || witness.EndpointProof != rollbackRuntimeProof(attempt.Input.ID, endpointBytes) ||
		witness.EndpointProof != endpoint.Proof {
		return invalidBackingRuntime()
	}
	raw, err := EncodeBackingPostgresRollbackWitness(witness)
	if err != nil || rollbackRuntimeProof(attempt.Input.ID, raw) != serving.Proof ||
		source.Checkpoint.Evidence != serving.Proof || *attempt.Result != serving.Proof {
		return invalidBackingRuntime()
	}
	return nil
}

func openRetainedRollbackArtifact(raw []byte, forward change.Plan, original change.DirectPredecessor,
	replication *change.PostgresReplicationRuntimePin,
) (*agentpb.ComposeArtifact, error) {
	artifact := &agentpb.ComposeArtifact{}
	digest := sha256.Sum256(raw)
	if len(raw) == 0 || len(raw) > executionplan.MaximumPlanBytes || proto.Unmarshal(raw, artifact) != nil ||
		hex.EncodeToString(digest[:]) != original.AppliedArtifactSHA256 {
		return nil, invalidBackingRuntime()
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, invalidBackingRuntime()
	}
	root, found := strings.CutSuffix(
		artifact.GetAuthorizedVolumeDir(),
		"/platform/"+forward.BackingProject+"/"+forward.Environment,
	)
	if !found {
		return nil, invalidBackingRuntime()
	}
	encoded, _, err := executionplan.CaptureBackingInstancePredecessor(forward.PriorRuntime.ID, root,
		executionplan.BackingInstancePredecessorCapture{Target: original.Target, HostID: original.HostID,
			ServingRevision: original.ServingRevision, ConsumerNetworkID: original.ConsumerNetworkID, Applied: artifact})
	if err != nil {
		return nil, invalidBackingRuntime()
	}
	opened, err := executionplan.OpenPostgresRollbackOriginalPredecessor(
		encoded,
		forward,
		original.HostID,
		root,
		original,
		replication,
	)
	if err != nil || opened != original {
		return nil, invalidBackingRuntime()
	}
	return artifact, nil
}

func rollbackRuntimeProof(inputID string, raw []byte) workexecution.Input {
	digest := sha256.Sum256(raw)
	return workexecution.Input{ID: inputID, SHA256: hex.EncodeToString(digest[:])}
}

func cloneBackingRollbackRuntimeReceipt(source BackingRollbackRuntimeReceipt) BackingRollbackRuntimeReceipt {
	if source.OriginalReplication != nil {
		original := *source.OriginalReplication
		source.OriginalReplication = &original
	}
	for _, field := range []**workexecution.Input{&source.ForwardPlan.RestoreArtifact, &source.ForwardPlan.PriorRuntime, &source.ForwardPlan.PriorAbsence} {
		if *field != nil {
			value := **field
			*field = &value
		}
	}
	source.ForwardProgress.Receipts = slices.Clone(source.ForwardProgress.Receipts)
	source.Progress.Receipts = slices.Clone(source.Progress.Receipts)
	if source.ForwardProgress.Pending != nil {
		pending := *source.ForwardProgress.Pending
		source.ForwardProgress.Pending = &pending
	}
	if source.Progress.Pending != nil {
		pending := *source.Progress.Pending
		source.Progress.Pending = &pending
	}
	return source
}
