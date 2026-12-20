package environmentprojection

import (
	"crypto/sha256"
	"encoding/hex"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const BackingPostgresRestoreWitnessKind = "backing-change-postgres-verify-serving"

// BackingPostgresRestoreWitness is the immutable typed evidence covered by the
// terminal VerifyServing receipt. It cannot be synthesized from desired state.
type BackingPostgresRestoreWitness struct {
	AttemptID     string                                   `json:"attempt_id"`
	GrantRevision int64                                    `json:"grant_revision"`
	Observation   executionplan.PostgresServingObservation `json:"observation"`
}

type BackingRestoreRuntimeReceipt struct {
	Plan            change.Plan                      `json:"plan"`
	Cutover         change.Cutover                   `json:"cutover"`
	Witness         BackingPostgresRestoreWitness    `json:"witness"`
	ImageReference  string                           `json:"image_reference"`
	Files           []*agentpb.MaterializeFile       `json:"files"`
	ManagedEndpoint *change.ManagedEndpointAuthority `json:"managed_endpoint,omitempty"`
}

func EncodeBackingPostgresRestoreWitness(witness BackingPostgresRestoreWitness) ([]byte, error) {
	if ids.Validate(ids.KindAttempt, witness.AttemptID) != nil || witness.GrantRevision <= 0 ||
		witness.Observation.Validate() != nil {
		return nil, invalidBackingRuntime()
	}
	return recordcodec.Encode(BackingPostgresRestoreWitnessKind, witness)
}

// SelectBackingRestoreRuntime independently binds the sealed Compose settings
// and terminal healthy server proof to a completed native restore attempt.
func SelectBackingRestoreRuntime(
	source BackingRuntimeReceipt,
	encodedArtifact []byte,
) (*agentpb.ComposeArtifact, *agentpb.ComposeService, error) {
	proof, attempt, checkpoint := source.Restore, source.Attempt, source.Checkpoint
	if proof == nil || backingRuntimeKinds(source) != 1 || source.Adapter != "postgres" ||
		!recordcodec.ValidSHA256(source.ManagedReleaseSHA256) ||
		attempt.Validate() != nil ||
		attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt == nil ||
		attempt.Result == nil ||
		attempt.Outcome != workexecution.Succeeded ||
		!attempt.FinishedAt.Equal(source.AcknowledgedAt) ||
		checkpoint.AttemptID != attempt.ID ||
		checkpoint.Evidence.Validate() != nil ||
		checkpoint.Evidence.ID != attempt.Input.ID ||
		checkpoint.Sequence != 12 ||
		checkpoint.RecordedAt.Before(*attempt.StartedAt) ||
		checkpoint.RecordedAt.After(source.AcknowledgedAt) ||
		proof.Witness.AttemptID != attempt.ID ||
		proof.Witness.Observation.ObservedAt.Before(*attempt.StartedAt) ||
		proof.Witness.Observation.ObservedAt.After(checkpoint.RecordedAt) ||
		!proof.Plan.Operation.ReplacesFromRecoveryPoint() ||
		(proof.Plan.Mode != change.Direct && proof.Plan.Mode != change.Managed) ||
		(proof.Plan.Mode == change.Managed) != (proof.ManagedEndpoint != nil) ||
		source.ServiceID != proof.Plan.Service ||
		proof.Cutover.Plan != attempt.Input ||
		proof.Cutover.Validate(proof.Plan) != nil ||
		proof.Cutover.Pending != nil ||
		len(proof.Cutover.Receipts) != 6 {
		return nil, nil, invalidBackingRuntime()
	}
	serving := proof.Cutover.Receipts[5]
	witness, err := EncodeBackingPostgresRestoreWitness(proof.Witness)
	if err != nil {
		return nil, nil, err
	}
	defer clear(witness)
	digest := sha256.Sum256(witness)
	if serving.Effect.Step != change.VerifyServing || serving.Proof.ID != attempt.Input.ID ||
		serving.Proof.SHA256 != hex.EncodeToString(digest[:]) || *attempt.Result != serving.Proof {
		return nil, nil, invalidBackingRuntime()
	}
	digest = sha256.Sum256(encodedArtifact)
	if source.ArtifactSHA256 != hex.EncodeToString(digest[:]) ||
		source.LocalImageID != proof.Witness.Observation.Candidate.Prepared.LocalImageID {
		return nil, nil, invalidBackingRuntime()
	}
	artifact := &agentpb.ComposeArtifact{}
	localImage, err := hex.DecodeString(source.LocalImageID[len("sha256:"):])
	if err != nil || proto.Unmarshal(encodedArtifact, artifact) != nil {
		return nil, nil, invalidBackingRuntime()
	}
	runtime := &agentpb.BackingInstanceRuntime{
		RenderGeneration:   source.RenderGeneration,
		ImageReference:     proof.ImageReference,
		LocalImageIdSha256: localImage,
		Compose:            artifact,
		Files:              proof.Files,
	}
	physicalID, err := validatePublishedPostgresRestoreRuntime(source, runtime)
	if err != nil || executionplan.ValidateVerifiedPostgresAssignmentCandidate(
		proof.Witness.Observation.Candidate.Prepared, proof.Plan, runtime, proof.Cutover.Receipts[0]) != nil {
		return nil, nil, invalidBackingRuntime()
	}
	workload, err := backingruntimefact.Workload(artifact, physicalID, proof.Plan.ID, source.RenderGeneration)
	if err != nil {
		return nil, nil, err
	}
	return artifact, workload, nil
}

func validatePublishedPostgresRestoreRuntime(
	source BackingRuntimeReceipt,
	runtime *agentpb.BackingInstanceRuntime,
) (string, error) {
	proof, attempt := source.Restore, source.Attempt
	if proof.ManagedEndpoint == nil {
		_, reference, err := executionplan.CaptureBackingInstanceRuntime(
			proof.Plan.CandidateInput.ID,
			proof.Plan,
			runtime,
		)
		if err != nil || reference != proof.Plan.CandidateInput {
			return "", invalidBackingRuntime()
		}
		return source.ServiceID, nil
	}
	authority := *proof.ManagedEndpoint
	endpoint := proof.Cutover.Receipts[4]
	serving := proof.Cutover.Receipts[5]
	reference, err := authority.Reference(proof.Plan)
	if err != nil || endpoint.Effect.Step != change.SwitchEndpoint ||
		endpoint.ObservedEndpointEpoch != authority.Transition.After.Generation ||
		serving.Effect.After != endpoint.Proof || serving.ObservedEndpointEpoch != authority.Transition.After.Generation ||
		executionplan.ValidateManagedPostgresCandidateNetwork(proof.Witness.Observation.Candidate, authority) != nil {
		return "", invalidBackingRuntime()
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime)
	if err != nil {
		return "", invalidBackingRuntime()
	}
	defer clear(raw)
	if _, err := executionplan.OpenManagedPostgresPreparation(proof.Plan, authority, reference, attempt.Executor.HostID, raw); err != nil {
		return "", err
	}
	return authority.CandidateServiceID, nil
}
