package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type MySQLFenceObservation struct {
	ObservedAt time.Time
	Present    *backingchange.MySQLFencePresent
	Absence    *backingchange.MySQLFenceAbsence
}

func EncodeMySQLFenceReport(scope *agentpb.BackingChangeMySQLFenceCandidateRequest, proof MySQLFenceObservation) (
	*agentpb.BackingChangeMySQLFenceReport, error,
) {
	return encodeMySQLFenceReport(scope, proof, nil)
}

func encodeMySQLFenceReport(scope *agentpb.BackingChangeMySQLFenceCandidateRequest, proof MySQLFenceObservation,
	recovered *agentpb.BackingChangeMySQLFenceReadbackScope,
) (
	*agentpb.BackingChangeMySQLFenceReport, error,
) {
	if proof.ObservedAt.IsZero() || (proof.Present == nil) == (proof.Absence == nil) {
		return nil, invalidBackingChangeDelivery()
	}
	report := &agentpb.BackingChangeMySQLFenceReport{
		Scope:      proto.CloneOf(scope),
		ObservedAt: timestamppb.New(proof.ObservedAt),
		Recovered:  proto.CloneOf(recovered),
	}
	if present := proof.Present; present != nil {
		if present.Status != "exited" || !present.RestartDisabled || present.ExitCode != 0 ||
			!present.EngineLogPrefix.Valid() {
			return nil, invalidBackingChangeDelivery()
		}
		report.Proof = &agentpb.BackingChangeMySQLFenceReport_Present{Present: &agentpb.BackingChangeMySQLFencePresent{
			ContainerId: present.ContainerID, StartedAt: timestamppb.New(present.StartedAt), FinishedAt: timestamppb.New(present.FinishedAt),
			Storage: encodeMySQLFenceStorage(
				present.Storage,
			), EngineLogPrefix: encodeMySQLFenceLogPrefix(present.EngineLogPrefix),
			EngineShutdownSha256: bytes.Clone(present.EngineShutdownSHA256[:]),
		}}
	} else {
		absence := proof.Absence
		report.Proof = &agentpb.BackingChangeMySQLFenceReport_Absence{Absence: &agentpb.BackingChangeMySQLFenceAbsence{
			ProjectId: absence.ProjectID, EnvironmentId: absence.EnvironmentID, ServiceId: absence.ServiceID,
			PriorContainerId: absence.PriorContainerID, ConsumerNetworkId: absence.ConsumerNetworkID,
			ConsumerDockerId: absence.ConsumerDockerID, DormantCandidateId: absence.DormantCandidateID,
			ObservedVolumeIds: slices.Clone(absence.ObservedVolumeIDs), CheckedConsumerIds: slices.Clone(absence.CheckedConsumerIDs),
			CheckedAttachIds: slices.Clone(absence.CheckedAttachIDs),
		}}
	}
	if _, err := DecodeMySQLFenceReport(report); err != nil {
		return nil, err
	}
	return report, nil
}

func DecodeMySQLFenceReport(wire *agentpb.BackingChangeMySQLFenceReport) (MySQLFenceObservation, error) {
	var zero MySQLFenceObservation
	if wire == nil || RejectUnknown(wire) != nil || wire.GetObservedAt().CheckValid() != nil ||
		wire.GetObservedAt().AsTime().IsZero() ||
		(wire.GetPresent() == nil) == (wire.GetAbsence() == nil) {
		return zero, invalidBackingChangeDelivery()
	}
	if _, err := MySQLFenceCandidateRoute(wire.GetScope()); err != nil {
		return zero, err
	}
	proof := MySQLFenceObservation{ObservedAt: wire.GetObservedAt().AsTime().UTC()}
	if present := wire.GetPresent(); present != nil {
		storage := decodeMySQLFenceStorage(present.GetStorage())
		prefix, err := decodeMySQLFenceLogPrefix(present.GetEngineLogPrefix())
		if err != nil || !prefix.Valid() || !storage.Valid() || !backupCheckpointHexID(present.GetContainerId()) ||
			present.GetStartedAt().CheckValid() != nil || present.GetFinishedAt().CheckValid() != nil ||
			!nonzeroMySQLDigest(
				present.GetEngineShutdownSha256(),
			) || bytes.Equal(present.GetEngineShutdownSha256(), prefix.SHA256[:]) {
			return zero, invalidBackingChangeDelivery()
		}
		start, finish := present.GetStartedAt().AsTime().UTC(), present.GetFinishedAt().AsTime().UTC()
		if start.IsZero() || !finish.After(start) || finish.After(proof.ObservedAt) {
			return zero, invalidBackingChangeDelivery()
		}
		proof.Present = &backingchange.MySQLFencePresent{
			ContainerID:          present.GetContainerId(),
			Status:               "exited",
			RestartDisabled:      true,
			StartedAt:            start,
			FinishedAt:           finish,
			Storage:              storage,
			EngineLogPrefix:      prefix,
			EngineShutdownSHA256: [sha256.Size]byte(present.GetEngineShutdownSha256()),
		}
		return proof, validateMySQLFenceReadbackObservation(wire, proof)
	}
	absence := wire.GetAbsence()
	if !validMySQLFenceAbsenceWire(absence) {
		return zero, invalidBackingChangeDelivery()
	}
	proof.Absence = &backingchange.MySQLFenceAbsence{
		ProjectID:          absence.GetProjectId(),
		EnvironmentID:      absence.GetEnvironmentId(),
		ServiceID:          absence.GetServiceId(),
		PriorContainerID:   absence.GetPriorContainerId(),
		ConsumerNetworkID:  absence.GetConsumerNetworkId(),
		ConsumerDockerID:   absence.GetConsumerDockerId(),
		DormantCandidateID: absence.GetDormantCandidateId(),
		ObservedVolumeIDs: slices.Clone(
			absence.GetObservedVolumeIds(),
		),
		CheckedConsumerIDs: slices.Clone(absence.GetCheckedConsumerIds()),
		CheckedAttachIDs:   slices.Clone(absence.GetCheckedAttachIds()),
	}
	return proof, validateMySQLFenceReadbackObservation(wire, proof)
}

func validMySQLFenceAbsenceWire(wire *agentpb.BackingChangeMySQLFenceAbsence) bool {
	if ids.Validate(ids.KindProject, wire.GetProjectId()) != nil ||
		ids.Validate(ids.KindEnvironment, wire.GetEnvironmentId()) != nil ||
		ids.Validate(ids.KindService, wire.GetServiceId()) != nil ||
		ids.Validate(ids.KindNetwork, wire.GetConsumerNetworkId()) != nil ||
		!backupCheckpointHexID(wire.GetConsumerDockerId()) ||
		!backupCheckpointHexID(wire.GetDormantCandidateId()) ||
		wire.GetDormantCandidateId() == wire.GetPriorContainerId() ||
		wire.GetPriorContainerId() != "" && !backupCheckpointHexID(wire.GetPriorContainerId()) ||
		len(wire.GetCheckedAttachIds()) > maximumMySQLPrivateAccessConsumers ||
		len(wire.GetCheckedConsumerIds()) != 0 && len(wire.GetCheckedAttachIds()) == 0 ||
		len(wire.GetObservedVolumeIds()) == 0 ||
		len(wire.GetObservedVolumeIds()) > 2 {
		return false
	}
	previous := ""
	for _, id := range wire.GetObservedVolumeIds() {
		if ids.Validate(ids.KindVolume, id) != nil || id <= previous {
			return false
		}
		previous = id
	}
	previous = ""
	for _, id := range wire.GetCheckedAttachIds() {
		if ids.Validate(ids.KindAttach, id) != nil || id <= previous {
			return false
		}
		previous = id
	}
	previous = ""
	for _, id := range wire.GetCheckedConsumerIds() {
		if !backupCheckpointHexID(id) || id <= previous || id == wire.GetDormantCandidateId() ||
			id == wire.GetPriorContainerId() {
			return false
		}
		previous = id
	}
	return true
}

func MySQLFenceReportRoute(report *agentpb.BackingChangeMySQLFenceReport) (string, error) {
	if _, err := DecodeMySQLFenceReport(report); err != nil {
		return "", err
	}
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}

func EncodeMySQLFenceReceiptAck(
	report *agentpb.BackingChangeMySQLFenceReport,
	receipt backingchange.Receipt,
	revision int64,
) (
	*agentpb.BackingChangeMySQLFenceReceiptAck, error,
) {
	if _, err := DecodeMySQLFenceReport(report); err != nil {
		return nil, err
	}
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(receipt)
	if err != nil || len(encoded) > maximumMySQLFenceReceiptBytes {
		return nil, invalidBackingChangeDelivery()
	}
	ack := &agentpb.BackingChangeMySQLFenceReceiptAck{
		Scope: proto.CloneOf(report.GetScope()), ReportSha256: digest[:], ReceiptRevision: revision, Receipt: encoded,
	}
	if _, err := DecodeMySQLFenceReceiptAck(ack, report); err != nil {
		return nil, err
	}
	return ack, nil
}

func MySQLFenceReceiptAckRoute(ack *agentpb.BackingChangeMySQLFenceReceiptAck) (string, error) {
	if ack == nil || RejectUnknown(ack) != nil || !nonzeroMySQLDigest(ack.GetReportSha256()) ||
		ack.GetReceiptRevision() <= ack.GetScope().GetGrantRevision() || len(ack.GetReceipt()) == 0 ||
		len(ack.GetReceipt()) > maximumMySQLFenceReceiptBytes {
		return "", invalidBackingChangeDelivery()
	}
	if _, err := MySQLFenceCandidateRoute(ack.GetScope()); err != nil {
		return "", err
	}
	return hex.EncodeToString(ack.GetReportSha256()), nil
}

func DecodeMySQLFenceReceiptAck(
	ack *agentpb.BackingChangeMySQLFenceReceiptAck,
	report *agentpb.BackingChangeMySQLFenceReport,
) (
	backingchange.Receipt, error,
) {
	var zero backingchange.Receipt
	if _, err := MySQLFenceReceiptAckRoute(ack); err != nil || !proto.Equal(ack.GetScope(), report.GetScope()) {
		return zero, invalidBackingChangeDelivery()
	}
	digest, err := mySQLFenceMessageDigest(report)
	if err != nil || !bytes.Equal(ack.GetReportSha256(), digest[:]) {
		return zero, invalidBackingChangeDelivery()
	}
	var receipt backingchange.Receipt
	if json.Unmarshal(ack.GetReceipt(), &receipt) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, err := json.Marshal(receipt)
	if err != nil || !bytes.Equal(ack.GetReceipt(), canonical) || receipt.Effect.Step != backingchange.FenceOriginal ||
		receipt.Effect.Sequence != 2 || receipt.Observed != receipt.Effect.Target || receipt.Proof.Validate() != nil ||
		receipt.FinalCommit != (workexecution.Input{}) {
		return zero, invalidBackingChangeDelivery()
	}
	effect, err := json.Marshal(receipt.Effect)
	if err != nil || sha256.Sum256(effect) != [sha256.Size]byte(ack.GetScope().GetEffectSha256()) {
		return zero, invalidBackingChangeDelivery()
	}
	return receipt, nil
}
