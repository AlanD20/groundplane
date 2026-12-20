package environmentprojection

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const BackingPostgresRuntimeChangeServingWitnessKind = "backing-change-postgres-replication-verified-serving"

type backingRuntimeChangeAttempt struct {
	TaskID    string                 `json:"task_id"`
	WorkID    string                 `json:"work_id"`
	AttemptID string                 `json:"attempt_id"`
	Executor  workexecution.Identity `json:"executor"`
}

type backingRuntimeChangeServingRequest struct {
	GrantRevision int64                                    `json:"grant_revision"`
	Observation   executionplan.PostgresServingObservation `json:"observation"`
}

type backingRuntimeChangeServingWitness struct {
	Attempt             backingRuntimeChangeAttempt        `json:"attempt"`
	Request             backingRuntimeChangeServingRequest `json:"request"`
	AccessProofRevision int64                              `json:"access_proof_revision,omitempty"`
}

type backingRuntimeChangeCheckpointReport struct {
	Receipt       change.Receipt `json:"receipt"`
	GrantRevision int64          `json:"grant_revision"`
}

// BackingPostgresRuntimeChangeReceipt retains the verified post-cutover
// process and its observed restart policy with the immutable staged runtime.
type BackingPostgresRuntimeChangeReceipt struct {
	TaskCreatedAt              time.Time                                                `json:"task_created_at"`
	VerifyServingGrantRevision int64                                                    `json:"verify_serving_grant_revision"`
	AccessProofRevision        int64                                                    `json:"access_proof_revision,omitempty"`
	Plan                       change.Plan                                              `json:"plan"`
	Cutover                    change.Cutover                                           `json:"cutover"`
	RestartGrant               executionplan.PostgresReplicationReplacementRestartGrant `json:"restart_grant"`
	Restarted                  executionplan.PostgresReplicationReplacementRestarted    `json:"restarted"`
	ImageReference             string                                                   `json:"image_reference"`
	Files                      []*agentpb.MaterializeFile                               `json:"files"`
	ManagedEndpoint            *change.ManagedEndpointAuthority                         `json:"managed_endpoint,omitempty"`
	OriginalRetirementRecovery *BackingPostgresRuntimeChangeRecoveryGrant               `json:"original_retirement_recovery,omitempty"`
	ReplacementRestartRecovery *BackingPostgresRuntimeChangeRecoveryGrant               `json:"replacement_restart_recovery,omitempty"`
}

// BackingPostgresRuntimeChangeRecoveryGrant retains the native authorization
// for a late effect dispatched by a replacement Agent.
type BackingPostgresRuntimeChangeRecoveryGrant struct {
	Actor            workexecution.Identity `json:"actor"`
	ExecutorRevision int64                  `json:"executor_revision"`
	ScopeSHA256      string                 `json:"scope_sha256"`
}

// EncodeBackingPostgresRuntimeChangeServingWitness is the common producer
// for the native VerifyServing witness and its published runtime proof.
func EncodeBackingPostgresRuntimeChangeServingWitness(
	attempt workexecution.Attempt,
	grantRevision, accessProofRevision int64,
	observation executionplan.PostgresServingObservation,
) ([]byte, error) {
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil ||
		grantRevision <= 0 ||
		accessProofRevision != 0 && accessProofRevision <= grantRevision ||
		observation.Validate() != nil ||
		observation.ObservedAt.Before(*attempt.StartedAt) {
		return nil, invalidBackingRuntime()
	}
	witness := backingRuntimeChangeServingWitness{
		Attempt: runtimeChangeAttempt(attempt),
		Request: backingRuntimeChangeServingRequest{
			GrantRevision: grantRevision,
			Observation:   observation,
		},
		AccessProofRevision: accessProofRevision,
	}
	return recordcodec.Encode(BackingPostgresRuntimeChangeServingWitnessKind, witness)
}

func NewBackingPostgresRuntimeChangeReceipt(
	encodedArtifact []byte,
	managedReleaseSHA256 string,
	terminal workexecution.Attempt,
	checkpoint workexecution.Checkpoint,
	proof BackingPostgresRuntimeChangeReceipt,
) (*BackingRuntimeReceipt, error) {
	artifact := &agentpb.ComposeArtifact{}
	if terminal.FinishedAt == nil || len(encodedArtifact) > executionplan.MaximumPlanBytes ||
		proto.Unmarshal(encodedArtifact, artifact) != nil || len(artifact.GetServices()) != 1 {
		return nil, invalidBackingRuntime()
	}
	generation := proof.Restarted.Serving.Candidate.Prepared
	render := uint64(0)
	for _, label := range artifact.GetServices()[0].GetExpectedLabels() {
		if label.GetKey() == "com.groundplane.render-generation" {
			parsed, err := strconv.ParseUint(label.GetValue(), 10, 64)
			if err != nil {
				return nil, invalidBackingRuntime()
			}
			render = parsed
		}
	}
	digest := sha256.Sum256(encodedArtifact)
	source := BackingRuntimeReceipt{
		ServiceID:            proof.Plan.Service,
		Adapter:              "postgres",
		ArtifactSHA256:       hex.EncodeToString(digest[:]),
		LocalImageID:         generation.LocalImageID,
		ManagedReleaseSHA256: managedReleaseSHA256,
		Attempt:              terminal,
		Checkpoint:           checkpoint,
		RenderGeneration:     render,
		AcknowledgedAt:       *terminal.FinishedAt,
		RuntimeChange:        &proof,
	}
	if _, _, err := SelectBackingPostgresRuntimeChange(source, encodedArtifact); err != nil {
		return nil, err
	}
	return CloneBackingRuntimeReceipt(&source), nil
}

// SelectBackingPostgresRuntimeChange reopens only the exact reviewed artifact
// and the successful runtime change evidence. The artifact's temporary restart
// policy is separate from the observed final running policy.
func SelectBackingPostgresRuntimeChange(
	source BackingRuntimeReceipt,
	encodedArtifact []byte,
) (*agentpb.ComposeArtifact, *agentpb.ComposeService, error) {
	proof, terminal, checkpoint := source.RuntimeChange, source.Attempt, source.Checkpoint
	if proof == nil || backingRuntimeKinds(source) != 1 || source.Adapter != "postgres" ||
		!recordcodec.ValidSHA256(source.ManagedReleaseSHA256) ||
		terminal.Validate() != nil ||
		terminal.Direction != workexecution.Forward ||
		terminal.Executor.Executor != workexecution.Agent ||
		terminal.StartedAt == nil ||
		terminal.FinishedAt == nil ||
		terminal.Result == nil ||
		terminal.Outcome != workexecution.Succeeded ||
		!terminal.FinishedAt.Equal(source.AcknowledgedAt) ||
		!recordcodec.IsCanonicalUTC(source.AcknowledgedAt) ||
		!recordcodec.IsCanonicalUTC(proof.TaskCreatedAt) ||
		proof.TaskCreatedAt.After(terminal.AssignedAt) ||
		checkpoint.AttemptID != terminal.ID ||
		checkpoint.Sequence != 12 ||
		checkpoint.Evidence.Validate() != nil ||
		checkpoint.StageID != ids.DeriveAt(
			ids.KindStep,
			proof.TaskCreatedAt,
			terminal.TaskID,
			"backing-change/"+string(change.VerifyServing),
		) ||
		!recordcodec.IsCanonicalUTC(checkpoint.RecordedAt) ||
		checkpoint.RecordedAt.Before(*terminal.StartedAt) ||
		checkpoint.RecordedAt.After(source.AcknowledgedAt) ||
		!workloadimage.LocalIDValid(source.LocalImageID) ||
		proof.Plan.Operation != change.ChangeRuntime ||
		source.ServiceID != proof.Plan.Service ||
		proof.Plan.PriorRuntime == nil ||
		(proof.Plan.Mode == change.Managed) != (proof.ManagedEndpoint != nil) ||
		proof.Cutover.Plan != terminal.Input ||
		proof.Cutover.Validate(proof.Plan) != nil ||
		proof.Cutover.Pending != nil ||
		len(proof.Cutover.Receipts) != 6 {
		return nil, nil, invalidBackingRuntime()
	}
	if err := validatePostgresRuntimeChangeLineage(*proof, terminal, checkpoint); err != nil {
		return nil, nil, err
	}
	digest := sha256.Sum256(encodedArtifact)
	artifact := &agentpb.ComposeArtifact{}
	if len(encodedArtifact) > executionplan.MaximumPlanBytes ||
		source.ArtifactSHA256 != hex.EncodeToString(digest[:]) ||
		proto.Unmarshal(encodedArtifact, artifact) != nil ||
		artifact.GetOwnerId() != proof.Plan.Environment ||
		len(artifact.GetServices()) != 1 ||
		source.LocalImageID != proof.Restarted.Serving.Candidate.Prepared.LocalImageID {
		return nil, nil, invalidBackingRuntime()
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil || !bytes.Equal(canonical, encodedArtifact) {
		return nil, nil, invalidBackingRuntime()
	}
	localImage, err := hex.DecodeString(source.LocalImageID[len("sha256:"):])
	if err != nil {
		return nil, nil, invalidBackingRuntime()
	}
	runtime := &agentpb.BackingInstanceRuntime{
		RenderGeneration:   source.RenderGeneration,
		ImageReference:     proof.ImageReference,
		LocalImageIdSha256: localImage,
		Compose:            artifact,
		Files:              proof.Files,
	}
	physicalID, err := validatePublishedPostgresRuntimeChange(*proof, terminal, runtime)
	if err != nil {
		return nil, nil, err
	}
	workload, err := backingruntimefact.Workload(artifact, physicalID, proof.Plan.ID, source.RenderGeneration)
	if err != nil {
		return nil, nil, err
	}
	return artifact, workload, nil
}

func validatePostgresRuntimeChangeLineage(proof BackingPostgresRuntimeChangeReceipt, terminal workexecution.Attempt,
	checkpoint workexecution.Checkpoint,
) error {
	plan, receipts, restart := proof.Plan, proof.Cutover.Receipts, proof.RestartGrant
	original, serving := restart.OriginalGrant, receipts[5]
	basis := original.Basis
	started := basis.Serving.Candidate
	finalProof, err := proof.Restarted.Reference(restart)
	if err != nil || finalProof != *terminal.Result || !restart.Replay ||
		!validPostgresRuntimeChangeEffectWindow(terminal, original.Revision, original.AdmittedAt, original.ExpiresAt,
			executionplan.PostgresReplicationOriginalRetirementWindow, proof.OriginalRetirementRecovery) ||
		!validPostgresRuntimeChangeEffectWindow(terminal, restart.Revision, restart.AdmittedAt, restart.ExpiresAt,
			executionplan.PostgresReplicationReplacementRestartWindow, proof.ReplacementRestartRecovery) ||
		!validPostgresRuntimeChangeRecoveryOrder(proof.OriginalRetirementRecovery, proof.ReplacementRestartRecovery) ||
		original.AdmittedAt.Before(checkpoint.RecordedAt) ||
		proof.Restarted.Serving.ObservedAt.After(*terminal.FinishedAt) ||
		started.StartedAt.Before(*terminal.StartedAt) || basis.Serving.ObservedAt.After(checkpoint.RecordedAt) ||
		proof.VerifyServingGrantRevision >= basis.ServingRevision || proof.AccessProofRevision >= basis.ServingRevision {
		return invalidBackingRuntime()
	}
	fence, endpoint, enabled := receipts[1], receipts[4], receipts[3]
	fenceProof, err := basis.Fence.Reference()
	generation, generationErr := started.Prepared.Generation()
	origin := basis.Fence.Intent.Original.Target
	if err != nil || generationErr != nil || basis.Fence.Intent.Binding.Mode != plan.Mode ||
		basis.Fence.Intent.Effect != fence.Effect ||
		fenceProof != fence.Proof ||
		basis.Fence.ObservedAt.Before(*terminal.StartedAt) ||
		origin.Engine != change.Postgres ||
		plan.Mode == change.Direct && origin.ServiceID != plan.Service ||
		origin.ProjectID != plan.BackingProject ||
		origin.EnvironmentID != plan.Environment ||
		origin.DataVolumeID != plan.PriorVolume ||
		basis.ServingProof != serving.Proof ||
		enabled.Observed != generation ||
		endpoint.Observed != generation ||
		serving.Observed != generation ||
		serving.Effect.After != endpoint.Proof {
		return invalidBackingRuntime()
	}
	servingBytes, err := EncodeBackingPostgresRuntimeChangeServingWitness(
		terminal,
		proof.VerifyServingGrantRevision,
		proof.AccessProofRevision,
		basis.Serving,
	)
	if err != nil || runtimeChangeEvidence(terminal.Input.ID, servingBytes) != serving.Proof {
		return invalidBackingRuntime()
	}
	native, err := recordcodec.Encode("backing-change-receipt", struct {
		Attempt backingRuntimeChangeAttempt          `json:"attempt"`
		Report  backingRuntimeChangeCheckpointReport `json:"report"`
	}{Attempt: runtimeChangeAttempt(terminal), Report: backingRuntimeChangeCheckpointReport{Receipt: serving, GrantRevision: proof.VerifyServingGrantRevision}})
	if err != nil || runtimeChangeEvidence(terminal.Input.ID, native) != checkpoint.Evidence {
		return invalidBackingRuntime()
	}
	return nil
}

func validPostgresRuntimeChangeEffectWindow(terminal workexecution.Attempt, revision int64, admitted, expires time.Time,
	window time.Duration, recovery *BackingPostgresRuntimeChangeRecoveryGrant,
) bool {
	if recovery == nil {
		return !expires.After(terminal.Deadline)
	}
	actor := recovery.Actor
	return !admitted.Before(terminal.Deadline) && expires.Sub(admitted) == window &&
		actor.Validate() == nil && actor.Executor == workexecution.Agent && actor.HostID == terminal.Executor.HostID &&
		actor.Generation > terminal.Executor.Generation &&
		recovery.ExecutorRevision > 0 && recovery.ExecutorRevision < revision && recordcodec.ValidNonZeroSHA256(recovery.ScopeSHA256)
}

func validPostgresRuntimeChangeRecoveryOrder(original, restart *BackingPostgresRuntimeChangeRecoveryGrant) bool {
	if original == nil {
		return true
	}
	return restart != nil &&
		(restart.Actor == original.Actor && restart.ExecutorRevision >= original.ExecutorRevision ||
			restart.Actor.Generation > original.Actor.Generation && restart.ExecutorRevision > original.ExecutorRevision)
}

func validatePublishedPostgresRuntimeChange(proof BackingPostgresRuntimeChangeReceipt, terminal workexecution.Attempt,
	runtime *agentpb.BackingInstanceRuntime,
) (string, error) {
	plan, endpoint := proof.Plan, proof.Cutover.Receipts[4]
	candidate := proof.Restarted.Serving.Candidate
	physical, compose := candidate.Prepared, runtime.GetCompose()
	workload, incumbent := compose.GetServices()[0], proof.RestartGrant.OriginalGrant.Basis.Fence.Intent.Binding.Serving
	network, err := networkname.New(incumbent.Network)
	if err != nil || physical.Input != plan.CandidateInput || physical.ArtifactID != compose.GetArtifactId() ||
		physical.DataVolumeID != plan.CandidateVolume || candidate.Network != network || candidate.NetworkID != incumbent.NetworkID ||
		candidate.EndpointID == incumbent.EndpointID {
		return "", invalidBackingRuntime()
	}
	if proof.ManagedEndpoint == nil {
		_, reference, err := executionplan.CaptureBackingInstanceRuntime(plan.CandidateInput.ID, plan, runtime)
		if err != nil || reference != plan.CandidateInput || endpoint.ObservedEndpointEpoch != 0 {
			return "", invalidBackingRuntime()
		}
		target := change.FenceTarget{Engine: change.Postgres, ProjectID: plan.BackingProject, ServiceID: plan.Service,
			ComposeName: workload.GetComposeName(), ImageID: physical.LocalImageID, DataVolumeID: plan.CandidateVolume}
		if err := executionplan.ValidateDirectBackingStorage(target, compose, incumbent.Network); err != nil {
			return "", err
		}
		return plan.Service, nil
	}
	authority := *proof.ManagedEndpoint
	reference, err := authority.Reference(plan)
	if err != nil || endpoint.ObservedEndpointEpoch != authority.Transition.After.Generation ||
		incumbent.Network != authority.UpstreamNetwork.ID || incumbent.NetworkID != authority.UpstreamNetwork.DockerID ||
		incumbent.Address != authority.Transition.Before.Upstream ||
		executionplan.ValidateManagedPostgresCandidateNetwork(candidate, authority) != nil {
		return "", invalidBackingRuntime()
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime)
	if err != nil {
		return "", err
	}
	if _, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		authority,
		reference,
		terminal.Executor.HostID,
		raw,
	); err != nil {
		return "", err
	}
	return authority.CandidateServiceID, nil
}

func cloneBackingPostgresRuntimeChange(source BackingPostgresRuntimeChangeReceipt) BackingPostgresRuntimeChangeReceipt {
	if source.Plan.PriorRuntime != nil {
		prior := *source.Plan.PriorRuntime
		source.Plan.PriorRuntime = &prior
	}
	if source.Plan.PriorAbsence != nil {
		absence := *source.Plan.PriorAbsence
		source.Plan.PriorAbsence = &absence
	}
	if source.Plan.RestoreArtifact != nil {
		artifact := *source.Plan.RestoreArtifact
		source.Plan.RestoreArtifact = &artifact
	}
	source.Cutover.Receipts = slices.Clone(source.Cutover.Receipts)
	if source.Cutover.Pending != nil {
		pending := *source.Cutover.Pending
		source.Cutover.Pending = &pending
	}
	source.Files = slices.Clone(source.Files)
	for i, file := range source.Files {
		source.Files[i] = proto.CloneOf(file)
	}
	if source.ManagedEndpoint != nil {
		authority := *source.ManagedEndpoint
		source.ManagedEndpoint = &authority
	}
	if source.OriginalRetirementRecovery != nil {
		recovery := *source.OriginalRetirementRecovery
		source.OriginalRetirementRecovery = &recovery
	}
	if source.ReplacementRestartRecovery != nil {
		recovery := *source.ReplacementRestartRecovery
		source.ReplacementRestartRecovery = &recovery
	}
	return source
}

func runtimeChangeAttempt(attempt workexecution.Attempt) backingRuntimeChangeAttempt {
	return backingRuntimeChangeAttempt{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
}

func runtimeChangeEvidence(id string, payload []byte) workexecution.Input {
	digest := sha256.Sum256(payload)
	return workexecution.Input{ID: id, SHA256: hex.EncodeToString(digest[:])}
}

func runtimeChangeConsumerNetwork(proof BackingPostgresRuntimeChangeReceipt) string {
	if proof.ManagedEndpoint != nil {
		return proof.ManagedEndpoint.ConsumerNetwork.ID
	}
	return proof.RestartGrant.OriginalGrant.Basis.Fence.Intent.Binding.Serving.Network
}
