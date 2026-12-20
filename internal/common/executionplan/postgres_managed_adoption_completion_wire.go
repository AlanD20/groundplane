package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// The completion carries the full Envoy proof and the reply echoes it. Keep
// both messages below the Agent channel's 5 MiB receive limit, with space for
// the request identity, receipt evidence, and outer protobuf envelopes.
const (
	ManagedPostgresAdoptionCompletionEnvelopeBytes = 4 * 1024 * 1024
	maximumManagedPostgresAdoptionCompletionWire   = ManagedPostgresAdoptionCompletionEnvelopeBytes - 1024
	maximumManagedPostgresAdoptionCompletionJSON   = maximumManagedPostgresAdoptionCompletionWire - 1024
)

type ManagedPostgresAdoptionCompletion struct {
	Topology        backingchange.ManagedPostgresTopology     `json:"topology"`
	Primary         postgres16protocol.RecoveryCatalogPrimary `json:"primary"`
	StableAlias     string                                    `json:"stable_alias"`
	ProxyArtifact   workexecution.Input                       `json:"proxy_artifact"`
	FenceRevision   int64                                     `json:"fence_revision"`
	FenceEvidence   workexecution.Input                       `json:"fence_evidence"`
	RuntimeRevision int64                                     `json:"runtime_revision"`
	RuntimeEvidence workexecution.Input                       `json:"runtime_evidence"`
	EnvoyReadback   []byte                                    `json:"envoy_readback"`
}

func EncodeManagedPostgresAdoptionCompletion(attempt workexecution.Attempt, completed ManagedPostgresAdoptionCompletion,
) (*agentpb.ManagedPostgresAdoptionRuntimeRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	if !validManagedPostgresAdoptionEnvoyReadback(completed.EnvoyReadback) {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	raw, err := json.Marshal(completed)
	if err != nil || len(raw) > maximumManagedPostgresAdoptionCompletionJSON {
		clear(raw)
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	return &agentpb.ManagedPostgresAdoptionRuntimeRequest{Attempt: identity,
		Payload: &agentpb.ManagedPostgresAdoptionRuntimeRequest_Completion{Completion: raw}}, nil
}

func OpenManagedPostgresAdoptionCompletion(
	wire *agentpb.ManagedPostgresAdoptionRuntimeRequest,
	actor workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresAdoptionCompletion, error) {
	var proof ManagedPostgresAdoptionCompletion
	if wire == nil || proto.Size(wire) > maximumManagedPostgresAdoptionCompletionWire || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, proof, invalidManagedPostgresAdoptionPlan()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), actor)
	if err != nil {
		return workexecution.Attempt{}, proof, err
	}
	if !decodeManagedAdoptionCanonicalValue(
		wire.GetCompletion(),
		&proof,
		maximumManagedPostgresAdoptionCompletionJSON,
	) ||
		!validManagedAdoptionFenceIdentity(attempt, attempt.ID, attempt.Input, proof.FenceEvidence) ||
		proof.RuntimeEvidence.ID != attempt.Input.ID ||
		proof.RuntimeEvidence.Validate() != nil ||
		proof.FenceRevision <= 0 ||
		proof.RuntimeRevision <= proof.FenceRevision ||
		!ValidManagedPostgresAdoptionArtifactReference(proof.ProxyArtifact) ||
		proof.Primary.Validate() != nil ||
		!validManagedPostgresAdoptionEnvoyReadback(proof.EnvoyReadback) {
		clear(proof.EnvoyReadback)
		return workexecution.Attempt{}, ManagedPostgresAdoptionCompletion{}, invalidManagedPostgresAdoptionPlan()
	}
	return attempt, proof, nil
}

func OpenManagedPostgresAdoptionCompletionReceipt(wire *agentpb.ManagedPostgresAdoptionRuntimeReply,
	request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) error {
	attempt, proof, err := OpenManagedPostgresAdoptionCompletion(
		request,
		managedAdoptionWireIdentity(request.GetAttempt()),
	)
	defer clear(proof.EnvoyReadback)
	if err != nil || wire == nil || proto.Size(wire) > maximumManagedPostgresAdoptionCompletionWire ||
		RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), request) || len(wire.GetGrant()) != 0 ||
		wire.GetRevision() <= proof.RuntimeRevision {
		return invalidManagedPostgresAdoptionPlan()
	}
	expected, err := backingchange.CaptureManagedPostgresInstallationEvidence(
		proof.Topology,
		attempt.Input.ID,
		proof.EnvoyReadback,
	)
	if err != nil || decodeManagedAdoptionInput(wire.GetEvidence()) != expected {
		return invalidManagedPostgresAdoptionPlan()
	}
	return nil
}

func validManagedPostgresAdoptionEnvoyReadback(raw []byte) bool {
	return len(raw) > 0 && len(raw) <= serviceproxy.MaximumObservationBytes
}
