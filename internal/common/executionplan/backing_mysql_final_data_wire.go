package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func EncodeMySQLFinalDataScope(
	attempt workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
) (*agentpb.BackingChangeMySQLFinalDataScope, error) {
	if attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		effect.Plan != attempt.Input || effect.Sequence != 3 || effect.Step != backingchange.VerifyFinalData ||
		effect.After.Validate() != nil || effect.Target.Runtime.Validate() != nil ||
		effect.CandidateInput != (workexecution.Input{}) || effect.FinalCommit != (workexecution.Input{}) || effect.EndpointEpoch != 0 || revision <= 0 {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	digest, err := mySQLFinalDataEffectSHA(effect)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLFinalDataScope{
		Attempt:       identity,
		GrantRevision: revision,
		EffectSha256:  digest[:],
	}, nil
}

func MySQLFinalDataScopeRoute(scope *agentpb.BackingChangeMySQLFinalDataScope) (string, error) {
	if scope.GetAttempt() == nil || RejectUnknown(scope) != nil || scope.GetGrantRevision() <= 0 ||
		!nonzeroMySQLDigest(scope.GetEffectSha256()) {
		return "", invalidBackingChangeDelivery()
	}
	return strconv.FormatInt(scope.GetGrantRevision(), 10) + "/" + hex.EncodeToString(scope.GetEffectSha256()), nil
}

func mySQLFinalDataEffectSHA(effect backingchange.Effect) ([sha256.Size]byte, error) {
	raw, err := json.Marshal(effect)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

// OpenMySQLFinalDataDelivery reopens the historical candidate and fence
// beneath the later, exact grant. It cannot confer write or start authority.
func OpenMySQLFinalDataDelivery(wire *agentpb.BackingChangeMySQLFinalDataDelivery, bound BoundBackingChange,
	started workexecution.Attempt, effect backingchange.Effect, revision int64, at time.Time,
) (MySQLFenceCandidateEvidence, error) {
	if !at.Before(started.Deadline) {
		return MySQLFenceCandidateEvidence{}, invalidBackingChangeDelivery()
	}
	return openMySQLFinalDataDelivery(wire, bound, started, effect, revision, at, at)
}

func openMySQLFinalDataDelivery(wire *agentpb.BackingChangeMySQLFinalDataDelivery, bound BoundBackingChange,
	started workexecution.Attempt, effect backingchange.Effect, revision int64, candidateAt, observedAt time.Time,
) (MySQLFenceCandidateEvidence, error) {
	var zero MySQLFenceCandidateEvidence
	scope, err := EncodeMySQLFinalDataScope(started, effect, revision)
	if err != nil || wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetScope(), scope) ||
		!workexecution.SameAssignment(bound.Attempt, started) ||
		!proto.Equal(wire.GetCandidate().GetScope(), wire.GetFenceReport().GetScope()) {
		return zero, invalidBackingChangeDelivery()
	}
	fence, err := DecodeMySQLFenceReceiptAck(wire.GetFenceAck(), wire.GetFenceReport())
	if err != nil || wire.GetFenceAck().GetReceiptRevision() >= revision || effect.After != fence.Proof {
		return zero, invalidBackingChangeDelivery()
	}
	historical := bound
	historical.Cutover, err = bound.Plan.NewCutover(started.Input)
	if err != nil {
		return zero, err
	}
	fenceRevision := wire.GetFenceReport().GetScope().GetGrantRevision()
	candidate, err := OpenMySQLFenceCandidateDelivery(
		wire.GetCandidate(),
		historical,
		started,
		fence.Effect,
		fenceRevision,
		candidateAt,
	)
	if err != nil {
		return zero, err
	}
	report, err := DecodeMySQLFenceReport(wire.GetFenceReport())
	if err != nil || report.ObservedAt.Before(candidate.GrantedAt) || report.ObservedAt.After(observedAt) ||
		(wire.GetFenceReport().GetRecovered() == nil && !report.ObservedAt.Before(started.Deadline)) ||
		(report.Present == nil) != (bound.Prior == nil) {
		return zero, invalidBackingChangeDelivery()
	}
	ordered := backingchange.Cutover{Plan: started.Input, Receipts: []backingchange.Receipt{candidate.Verified, fence}}
	final, err := ordered.Begin(bound.Plan)
	if err != nil || final.Pending == nil || *final.Pending != effect ||
		len(bound.Cutover.Receipts) > len(ordered.Receipts) {
		return zero, invalidBackingChangeDelivery()
	}
	for index, receipt := range bound.Cutover.Receipts {
		if receipt != ordered.Receipts[index] {
			return zero, invalidBackingChangeDelivery()
		}
	}
	if pending := bound.Cutover.Pending; pending != nil {
		switch pending.Sequence {
		case 1:
			if *pending != candidate.Verified.Effect {
				return zero, invalidBackingChangeDelivery()
			}
		case 2:
			if *pending != fence.Effect || bound.PendingGrantRevision != fenceRevision {
				return zero, invalidBackingChangeDelivery()
			}
		case 3:
			if *pending != effect || bound.PendingGrantRevision != revision {
				return zero, invalidBackingChangeDelivery()
			}
		default:
			return zero, invalidBackingChangeDelivery()
		}
	}
	return candidate, nil
}

type MySQLFinalDataReport struct {
	ObservedAt  time.Time
	Artifact    workexecution.Input
	FenceProof  workexecution.Input
	Observation MySQLFinalDataObservation
}

func EncodeMySQLFinalDataReport(
	scope *agentpb.BackingChangeMySQLFinalDataScope,
	proof MySQLFinalDataReport,
) (*agentpb.BackingChangeMySQLFinalDataReport, error) {
	observation := proof.Observation
	if _, err := MySQLFinalDataScopeRoute(scope); err != nil || proof.ObservedAt.IsZero() ||
		proof.Artifact.Validate() != nil || proof.FenceProof.Validate() != nil || observation.Validate() != nil {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangeMySQLFinalDataReport{
		Scope:            proto.CloneOf(scope),
		ObservedAt:       timestamppb.New(proof.ObservedAt),
		ArtifactId:       proof.Artifact.ID,
		ArtifactSha256:   proof.Artifact.SHA256,
		FenceProofId:     proof.FenceProof.ID,
		FenceProofSha256: proof.FenceProof.SHA256,
		Candidate:        EncodeDormantBackingCandidate(observation.Candidate),
		ConsumerDockerId: observation.ConsumerDockerID,
		Storage:          encodeMySQLFenceStorage(observation.Storage),
		CatalogSha256:    observation.CatalogSHA256[:],
		TreeSha256:       observation.TreeSHA256[:],
		Bytes:            observation.Bytes,
		Entries:          observation.Entries,
	}, nil
}

func DecodeMySQLFinalDataReport(wire *agentpb.BackingChangeMySQLFinalDataReport) (MySQLFinalDataReport, error) {
	var zero MySQLFinalDataReport
	if _, err := MySQLFinalDataScopeRoute(wire.GetScope()); err != nil || RejectUnknown(wire) != nil ||
		wire.GetObservedAt().CheckValid() != nil || wire.GetObservedAt().AsTime().IsZero() ||
		!nonzeroMySQLDigest(wire.GetCatalogSha256()) || !nonzeroMySQLDigest(wire.GetTreeSha256()) {
		return zero, invalidBackingChangeDelivery()
	}
	candidate, err := DecodeDormantBackingCandidate(wire.GetCandidate())
	if err != nil {
		return zero, err
	}
	report := MySQLFinalDataReport{ObservedAt: wire.GetObservedAt().AsTime(),
		Artifact:   workexecution.Input{ID: wire.GetArtifactId(), SHA256: wire.GetArtifactSha256()},
		FenceProof: workexecution.Input{ID: wire.GetFenceProofId(), SHA256: wire.GetFenceProofSha256()},
		Observation: MySQLFinalDataObservation{Candidate: candidate, ConsumerDockerID: wire.GetConsumerDockerId(),
			Storage: decodeMySQLFenceStorage(
				wire.GetStorage(),
			), CatalogSHA256: [sha256.Size]byte(wire.GetCatalogSha256()),
			TreeSHA256: [sha256.Size]byte(wire.GetTreeSha256()), Bytes: wire.GetBytes(), Entries: wire.GetEntries()},
	}
	if report.Artifact.Validate() != nil || report.FenceProof.Validate() != nil ||
		report.Observation.Validate() != nil ||
		validateRecoveredMySQLFinalData(wire, report.ObservedAt) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	return report, nil
}

func MySQLFinalDataReportRoute(wire *agentpb.BackingChangeMySQLFinalDataReport) (string, error) {
	if _, err := DecodeMySQLFinalDataReport(wire); err != nil {
		return "", err
	}
	digest, err := mySQLFenceMessageDigest(wire)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}

func EncodeMySQLFinalDataAck(
	report *agentpb.BackingChangeMySQLFinalDataReport,
	receipt backingchange.Receipt,
	revision int64,
) (
	*agentpb.BackingChangeMySQLFinalDataAck, error,
) {
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	ack := &agentpb.BackingChangeMySQLFinalDataAck{
		Scope:           proto.CloneOf(report.GetScope()),
		ReportSha256:    digest[:],
		ReceiptRevision: revision,
		Receipt:         raw,
	}
	if _, err := DecodeMySQLFinalDataAck(ack, report); err != nil {
		return nil, err
	}
	return ack, nil
}

func MySQLFinalDataAckRoute(ack *agentpb.BackingChangeMySQLFinalDataAck) (string, error) {
	if _, err := MySQLFinalDataScopeRoute(ack.GetScope()); err != nil || RejectUnknown(ack) != nil ||
		!nonzeroMySQLDigest(ack.GetReportSha256()) || ack.GetReceiptRevision() <= ack.GetScope().GetGrantRevision() ||
		len(ack.GetReceipt()) == 0 || len(ack.GetReceipt()) > maximumMySQLFenceReceiptBytes {
		return "", invalidBackingChangeDelivery()
	}
	return hex.EncodeToString(ack.GetReportSha256()), nil
}

func DecodeMySQLFinalDataAck(
	ack *agentpb.BackingChangeMySQLFinalDataAck,
	report *agentpb.BackingChangeMySQLFinalDataReport,
) (backingchange.Receipt, error) {
	var zero backingchange.Receipt
	proof, err := DecodeMySQLFinalDataReport(report)
	if err != nil || !proto.Equal(ack.GetScope(), report.GetScope()) {
		return zero, invalidBackingChangeDelivery()
	}
	_, err = MySQLFinalDataAckRoute(ack)
	digest, digestErr := mySQLFenceMessageDigest(report)
	if err != nil || digestErr != nil || !bytes.Equal(ack.GetReportSha256(), digest[:]) {
		return zero, invalidBackingChangeDelivery()
	}
	var receipt backingchange.Receipt
	if json.Unmarshal(ack.GetReceipt(), &receipt) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, err := json.Marshal(receipt)
	effectSum, sumErr := mySQLFinalDataEffectSHA(receipt.Effect)
	generation, generationErr := proof.Observation.Candidate.Generation()
	if err != nil || sumErr != nil || generationErr != nil || !bytes.Equal(ack.GetReceipt(), canonical) ||
		!bytes.Equal(
			effectSum[:],
			ack.GetScope().GetEffectSha256(),
		) || receipt.Effect.Step != backingchange.VerifyFinalData ||
		receipt.Effect.Sequence != 3 || receipt.Effect.After != proof.FenceProof || receipt.Effect.Target != generation ||
		receipt.Observed != generation || receipt.Proof.Validate() != nil || receipt.FinalCommit != (workexecution.Input{}) ||
		receipt.ObservedEndpointEpoch != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	return receipt, nil
}
