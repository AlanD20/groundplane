package executionplan

import (
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresRollbackStartedRuntime struct {
	ContainerID    string
	LocalImageID   string
	ArtifactSHA256 string
	NetworkID      string
	EndpointID     string
	Address        string
	StartedAt      time.Time
	Storage        backingchange.PostgresStorageIdentity
}

type PostgresRollbackStartedReport struct {
	GrantRevision int64
	Original      PostgresRollbackStartedRuntime
	Candidate     PostgresRollbackFencedRuntime
	ObservedAt    time.Time
}

func EncodePostgresRollbackStartedReport(attempt workexecution.Attempt, report PostgresRollbackStartedReport) (
	*agentpb.BackingChangePostgresRollbackStartedReport, error,
) {
	if attempt.StartedAt == nil || !report.valid(*attempt.StartedAt, attempt.Deadline) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := encodePostgresRollbackAttempt(attempt)
	if err != nil {
		return nil, err
	}
	original := report.Original
	return &agentpb.BackingChangePostgresRollbackStartedReport{
		Attempt: identity, GrantRevision: report.GrantRevision,
		Original: &agentpb.BackingChangePostgresRollbackStartedRuntime{
			ContainerId: original.ContainerID, LocalImageId: original.LocalImageID, ArtifactSha256: original.ArtifactSHA256,
			NetworkId: original.NetworkID, EndpointId: original.EndpointID, Address: original.Address,
			StartedAtUnixNano: original.StartedAt.UnixNano(), DataDevice: original.Storage.Device, DataInode: original.Storage.Inode,
		},
		Candidate: encodePostgresRollbackFence(report.Candidate), ObservedAtUnixNano: report.ObservedAt.UnixNano(),
	}, nil
}

func DecodePostgresRollbackStartedReport(
	wire *agentpb.BackingChangePostgresRollbackStartedReport,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresRollbackStartedReport, error,
) {
	var zero PostgresRollbackStartedReport
	attempt, err := decodePostgresRollbackAttempt(wire, wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	candidate, err := decodePostgresRollbackFence(wire.GetCandidate())
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	original := wire.GetOriginal()
	report := PostgresRollbackStartedReport{
		GrantRevision: wire.GetGrantRevision(), Candidate: candidate, ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
		Original: PostgresRollbackStartedRuntime{
			ContainerID: original.GetContainerId(), LocalImageID: original.GetLocalImageId(), ArtifactSHA256: original.GetArtifactSha256(),
			NetworkID: original.GetNetworkId(), EndpointID: original.GetEndpointId(), Address: original.GetAddress(),
			StartedAt: time.Unix(0, original.GetStartedAtUnixNano()).UTC(),
			Storage: backingchange.PostgresStorageIdentity{
				Device: original.GetDataDevice(),
				Inode:  original.GetDataInode(),
			},
		},
	}
	if !report.valid(attempt.AssignedAt, attempt.Deadline) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, report, nil
}

func EncodePostgresRollbackStartedAck(request *agentpb.BackingChangePostgresRollbackStartedReport,
	revision int64, proof workexecution.Input,
) (*agentpb.BackingChangePostgresRollbackStartedAck, error) {
	if !validPostgresRollbackStartedAck(request, revision, proof) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresRollbackStartedAck{Accepted: proto.CloneOf(request), ReceiptRevision: revision,
		ProofId: proof.ID, ProofSha256: proof.SHA256}, nil
}

func OpenPostgresRollbackStartedAck(ack *agentpb.BackingChangePostgresRollbackStartedAck,
	request *agentpb.BackingChangePostgresRollbackStartedReport,
) (workexecution.Input, int64, error) {
	proof := workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAccepted(), request) ||
		!validPostgresRollbackStartedAck(request, ack.GetReceiptRevision(), proof) {
		return workexecution.Input{}, 0, invalidBackingChangeDelivery()
	}
	return proof, ack.GetReceiptRevision(), nil
}

func validPostgresRollbackStartedAck(request *agentpb.BackingChangePostgresRollbackStartedReport,
	revision int64, proof workexecution.Input,
) bool {
	identity := rollbackEchoIdentity(request.GetAttempt())
	_, report, err := DecodePostgresRollbackStartedReport(request, identity)
	return err == nil && validPostgresRollbackAckRevision(report.GrantRevision, revision) &&
		validPostgresRollbackProof(request.GetAttempt(), proof)
}

func (report PostgresRollbackStartedReport) valid(earliest, deadline time.Time) bool {
	original := report.Original
	address, err := netip.ParseAddr(original.Address)
	return report.GrantRevision > 0 && report.Candidate.valid() && original.Storage.Valid() &&
		original.Storage != report.Candidate.Storage && original.ContainerID != report.Candidate.ContainerID &&
		validPostgresRollbackDigest(original.ContainerID) && workloadimage.LocalIDValid(original.LocalImageID) &&
		validPostgresRollbackDigest(original.ArtifactSHA256) && validPostgresRollbackDigest(original.NetworkID) &&
		validPostgresRollbackDigest(original.EndpointID) && err == nil && address.IsGlobalUnicast() &&
		!address.Is4In6() && address.Zone() == "" && address.String() == original.Address &&
		postgresRollbackWireInstant(original.StartedAt) && original.StartedAt.After(report.Candidate.FinishedAt) &&
		original.StartedAt.After(earliest) && postgresRollbackWireInstant(report.ObservedAt) &&
		!report.ObservedAt.Before(original.StartedAt) && report.ObservedAt.Before(deadline)
}

func validPostgresRollbackDigest(value string) bool {
	return backupCheckpointHexID(value) && strings.TrimLeft(value, "0") != ""
}
