package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// Leave space for the outer Controller message under the Agent's 5 MiB receive limit.
const maximumManagedPostgresAdoptionAssignmentBytes = 5<<20 - 64<<10

const (
	ManagedPostgresAdoptionStartExchangeKind   = "managed_postgres_adoption_start"
	ManagedPostgresAdoptionFenceExchangeKind   = "managed_postgres_adoption_fence"
	ManagedPostgresAdoptionRuntimeExchangeKind = "managed_postgres_adoption_runtime"
)

type ManagedPostgresAdoptionAssignment struct {
	Attempt           workexecution.Attempt
	Plan              ManagedPostgresAdoptionPlan
	Approved          workexecution.Input
	Primary           workexecution.Input
	Proxy             workexecution.Input
	IncumbentArtifact []byte
	PrimaryArtifact   []byte
	ProxyArtifact     []byte
	OwnerHeadRevision int64
	Recovery          *ManagedPostgresAdoptionRecoveryAssignment
}

type ManagedPostgresAdoptionRecoveryAssignment struct {
	Forward          workexecution.Attempt                         `json:"forward"`
	Boundary         ManagedPostgresAdoptionRecoveryBoundary       `json:"boundary"`
	BoundaryRevision int64                                         `json:"boundary_revision"`
	BoundaryEvidence workexecution.Input                           `json:"boundary_evidence"`
	History          []ManagedPostgresAdoptionCompensationBoundary `json:"history,omitempty"`
}

func (input *ManagedPostgresAdoptionAssignment) ClearArtifacts() {
	clear(input.Plan.PriorBytes)
	clear(input.IncumbentArtifact)
	clear(input.PrimaryArtifact)
	clear(input.ProxyArtifact)
}

func EncodeManagedPostgresAdoptionAssignment(input ManagedPostgresAdoptionAssignment,
	volumeRoot string,
) (*agentpb.ManagedPostgresAdoptionAssignment, error) {
	raw, approved, err := CaptureManagedPostgresAdoptionPlan(input.Plan, volumeRoot)
	if err != nil || approved != input.Approved || !validManagedPostgresAdoptionAssignment(input, volumeRoot) {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	attempt, err := workexecution.EncodeAgentAttempt(input.Attempt)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.ManagedPostgresAdoptionAssignment{
		Attempt: attempt, Plan: raw, Approved: encodeManagedAdoptionInput(approved),
		Primary: encodeManagedAdoptionInput(input.Primary), Proxy: encodeManagedAdoptionInput(input.Proxy),
		IncumbentArtifact: bytes.Clone(input.IncumbentArtifact),
		PrimaryArtifact:   bytes.Clone(input.PrimaryArtifact), ProxyArtifact: bytes.Clone(input.ProxyArtifact),
		OwnerHeadRevision: input.OwnerHeadRevision,
	}
	if input.Recovery != nil {
		wire.Recovery, err = json.Marshal(input.Recovery)
		if err != nil {
			return nil, err
		}
	}
	if proto.Size(wire) > maximumManagedPostgresAdoptionAssignmentBytes {
		clear(wire.Plan)
		clear(wire.IncumbentArtifact)
		clear(wire.PrimaryArtifact)
		clear(wire.ProxyArtifact)
		clear(wire.Recovery)
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	return wire, nil
}

func OpenManagedPostgresAdoptionAssignment(
	wire *agentpb.ManagedPostgresAdoptionAssignment,
	actor workexecution.Identity,
	volumeRoot string,
) (ManagedPostgresAdoptionAssignment, error) {
	var zero ManagedPostgresAdoptionAssignment
	if wire == nil || proto.Size(wire) > maximumManagedPostgresAdoptionAssignmentBytes || RejectUnknown(wire) != nil {
		return zero, invalidManagedPostgresAdoptionPlan()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), actor)
	approved := decodeManagedAdoptionInput(wire.GetApproved())
	plan, planErr := OpenManagedPostgresAdoptionPlan(wire.GetPlan(), approved, volumeRoot)
	input := ManagedPostgresAdoptionAssignment{
		Attempt: attempt, Plan: plan, Approved: approved,
		Primary: decodeManagedAdoptionInput(wire.GetPrimary()), Proxy: decodeManagedAdoptionInput(wire.GetProxy()),
		IncumbentArtifact: wire.GetIncumbentArtifact(),
		PrimaryArtifact:   wire.GetPrimaryArtifact(), ProxyArtifact: wire.GetProxyArtifact(),
		OwnerHeadRevision: wire.GetOwnerHeadRevision(),
	}
	if recovery := wire.GetRecovery(); len(recovery) != 0 {
		var captured ManagedPostgresAdoptionRecoveryAssignment
		if len(recovery) > 64<<10 || json.Unmarshal(recovery, &captured) != nil {
			return zero, invalidManagedPostgresAdoptionPlan()
		}
		reencoded, encodeErr := json.Marshal(captured)
		if encodeErr != nil || !bytes.Equal(reencoded, recovery) {
			return zero, invalidManagedPostgresAdoptionPlan()
		}
		input.Recovery = &captured
	}
	if err != nil || planErr != nil || !validManagedPostgresAdoptionAssignment(input, volumeRoot) {
		return zero, invalidManagedPostgresAdoptionPlan()
	}
	input.IncumbentArtifact = bytes.Clone(input.IncumbentArtifact)
	input.PrimaryArtifact = bytes.Clone(input.PrimaryArtifact)
	input.ProxyArtifact = bytes.Clone(input.ProxyArtifact)
	return input, nil
}

func validManagedPostgresAdoptionAssignment(input ManagedPostgresAdoptionAssignment, volumeRoot string) bool {
	if input.Attempt.FinishedAt != nil {
		return false
	}
	if input.Recovery == nil {
		return validManagedPostgresAdoptionArtifactWitness(input, volumeRoot)
	}
	recovery, captured := input.Attempt, input.Recovery
	forward := captured.Forward
	if recovery.Validate() != nil || recovery.Direction != workexecution.Recovery ||
		forward.FinishedAt == nil || forward.StartedAt == nil || forward.Outcome == workexecution.Succeeded ||
		forward.Result == nil || *forward.Result != captured.BoundaryEvidence || captured.BoundaryRevision <= 0 ||
		captured.Boundary.Disable == nil || len(captured.Boundary.Runtime) > 8 || len(captured.History) > 10 ||
		forward.Input != recovery.Input || forward.Executor.HostID != recovery.Executor.HostID ||
		forward.TaskID != recovery.TaskID || forward.WorkItemID != recovery.WorkItemID || forward.Number >= recovery.Number {
		return false
	}
	input.Attempt = forward
	return validManagedPostgresAdoptionArtifactWitness(input, volumeRoot)
}

func validManagedPostgresAdoptionArtifactWitness(input ManagedPostgresAdoptionAssignment, volumeRoot string) bool {
	attempt := input.Attempt
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		input.Approved.Validate() != nil ||
		!ValidManagedPostgresAdoptionArtifactReference(input.Primary) ||
		!ValidManagedPostgresAdoptionArtifactReference(input.Proxy) ||
		input.Primary.SHA256 == input.Proxy.SHA256 ||
		input.OwnerHeadRevision <= 0 ||
		input.OwnerHeadRevision > input.Plan.ReadRevision {
		return false
	}
	runtime, _, err := input.Plan.Runtime(volumeRoot)
	opened, priorErr := OpenPostgresRecoveryCatalogTarget(input.Plan.PriorBytes, input.Plan.Prior, volumeRoot)
	if err != nil || priorErr != nil || opened.Predecessor.HostID != attempt.Executor.HostID ||
		input.Primary.ID != runtime.PrimaryArtifactID || input.Proxy.ID != runtime.ProxyArtifactID {
		return false
	}
	if managedPostgresAdoptionArtifactWitness(input.Approved, input.Primary, input.Proxy) != attempt.Input {
		return false
	}
	incumbent := workexecution.Input{
		ID:     opened.Predecessor.AppliedArtifactID,
		SHA256: opened.Predecessor.AppliedArtifactSHA256,
	}
	var before, primary, proxy agentpb.ComposeArtifact
	defer func() {
		clear(before.CanonicalYaml)
		clear(primary.CanonicalYaml)
		clear(proxy.CanonicalYaml)
	}()
	return openManagedAdoptionArtifact(input.IncumbentArtifact, incumbent, &before) &&
		openManagedAdoptionArtifact(input.PrimaryArtifact, input.Primary, &primary) &&
		openManagedAdoptionArtifact(input.ProxyArtifact, input.Proxy, &proxy) &&
		ValidateManagedPostgresAdoptionVolumeMounts(&before, &primary, opened.Predecessor.Target.DataVolumeID) == nil
}

func openManagedAdoptionArtifact(raw []byte, ref workexecution.Input, artifact *agentpb.ComposeArtifact) bool {
	if len(raw) == 0 || len(raw) > MaximumPlanBytes {
		return false
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != ref.SHA256 {
		return false
	}
	if proto.Unmarshal(raw, artifact) != nil || RejectUnknown(artifact) != nil || artifact.GetArtifactId() != ref.ID {
		return false
	}
	canonical, err := proto.MarshalOptions{Deterministic: true}.Marshal(artifact)
	defer clear(canonical)
	return err == nil && bytes.Equal(canonical, raw)
}

// ValidManagedPostgresAdoptionArtifactReference checks a Compose configuration
// reference carried alongside the adoption execution plan.
func ValidManagedPostgresAdoptionArtifactReference(input workexecution.Input) bool {
	return ids.Validate(ids.KindConfig, input.ID) == nil && backupCheckpointHexID(input.SHA256) &&
		strings.TrimLeft(input.SHA256, "0") != ""
}

func managedPostgresAdoptionArtifactWitness(approved, primary, proxy workexecution.Input) workexecution.Input {
	// Match the artifact witness sealed in the native adoption Work record.
	type artifactPair struct {
		Primary workexecution.Input `json:"primary"`
		Proxy   workexecution.Input `json:"proxy"`
	}
	raw, err := json.Marshal(struct {
		Approved  workexecution.Input
		Artifacts artifactPair
	}{approved, artifactPair{Primary: primary, Proxy: proxy}})
	if err != nil {
		return workexecution.Input{}
	}
	digest := sha256.Sum256(append([]byte("groundplane/managed-postgres-adoption-artifacts/v1\x00"), raw...))
	return workexecution.Input{ID: approved.ID, SHA256: hex.EncodeToString(digest[:])}
}

func encodeManagedAdoptionInput(input workexecution.Input) *agentpb.WorkInputReference {
	raw, _ := hex.DecodeString(input.SHA256)
	return &agentpb.WorkInputReference{InputId: input.ID, Sha256: raw}
}

func decodeManagedAdoptionInput(wire *agentpb.WorkInputReference) workexecution.Input {
	return workexecution.Input{ID: wire.GetInputId(), SHA256: hex.EncodeToString(wire.GetSha256())}
}
