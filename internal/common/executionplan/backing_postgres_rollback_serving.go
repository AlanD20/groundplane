package executionplan

import (
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresRollbackServingReport struct {
	StartedRevision     int64
	Original            PostgresRollbackStartedRuntime
	Candidate           PostgresRollbackFencedRuntime
	StableAlias         string
	NetworkName         string
	ServerVersion       string
	PostmasterStartedAt time.Time
	Primary             bool
	CheckedAt           time.Time
	ObservedAt          time.Time
}

type PostgresRollbackServingReceipt struct {
	Revision      int64
	EndpointProof workexecution.Input
	ServingProof  workexecution.Input
	RecordedAt    time.Time
}

func EncodePostgresRollbackServingReport(attempt workexecution.Attempt, report PostgresRollbackServingReport) (
	*agentpb.BackingChangePostgresRollbackServingReport, error,
) {
	if attempt.StartedAt == nil || !report.valid(*attempt.StartedAt, attempt.Deadline) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := encodePostgresRollbackAttempt(attempt)
	if err != nil {
		return nil, err
	}
	original := report.Original
	return &agentpb.BackingChangePostgresRollbackServingReport{
		Attempt: identity, StartedRevision: report.StartedRevision,
		Original: &agentpb.BackingChangePostgresRollbackStartedRuntime{
			ContainerId: original.ContainerID, LocalImageId: original.LocalImageID, ArtifactSha256: original.ArtifactSHA256,
			NetworkId: original.NetworkID, EndpointId: original.EndpointID, Address: original.Address,
			StartedAtUnixNano: original.StartedAt.UnixNano(), DataDevice: original.Storage.Device, DataInode: original.Storage.Inode,
		},
		Candidate: encodePostgresRollbackFence(
			report.Candidate,
		), StableAlias: report.StableAlias, NetworkName: report.NetworkName,
		ServerVersion: report.ServerVersion, PostmasterStartedAtUnixNano: report.PostmasterStartedAt.UnixNano(), Primary: report.Primary,
		CheckedAtUnixNano: report.CheckedAt.UnixNano(), ObservedAtUnixNano: report.ObservedAt.UnixNano(),
	}, nil
}

func DecodePostgresRollbackServingReport(
	wire *agentpb.BackingChangePostgresRollbackServingReport,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresRollbackServingReport, error,
) {
	var zero PostgresRollbackServingReport
	attempt, err := decodePostgresRollbackAttempt(wire, wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	candidate, err := decodePostgresRollbackFence(wire.GetCandidate())
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	original := wire.GetOriginal()
	report := PostgresRollbackServingReport{
		StartedRevision: wire.GetStartedRevision(), Candidate: candidate, StableAlias: wire.GetStableAlias(), NetworkName: wire.GetNetworkName(),
		ServerVersion: wire.GetServerVersion(), Primary: wire.GetPrimary(),
		PostmasterStartedAt: time.Unix(0, wire.GetPostmasterStartedAtUnixNano()).UTC(),
		CheckedAt: time.Unix(0, wire.GetCheckedAtUnixNano()).
			UTC(),
		ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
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

func EncodePostgresRollbackServingAck(
	request *agentpb.BackingChangePostgresRollbackServingReport,
	receipt PostgresRollbackServingReceipt,
) (
	*agentpb.BackingChangePostgresRollbackServingAck, error,
) {
	if !receipt.valid(request) {
		return nil, invalidBackingChangeDelivery()
	}
	endpoint, _ := hex.DecodeString(receipt.EndpointProof.SHA256)
	serving, _ := hex.DecodeString(receipt.ServingProof.SHA256)
	return &agentpb.BackingChangePostgresRollbackServingAck{
		Accepted: proto.CloneOf(
			request,
		), ReceiptRevision: receipt.Revision, RecordedAtUnixNano: receipt.RecordedAt.UnixNano(),
		EndpointProof: &agentpb.WorkInputReference{InputId: receipt.EndpointProof.ID, Sha256: endpoint},
		ServingProof:  &agentpb.WorkInputReference{InputId: receipt.ServingProof.ID, Sha256: serving},
	}, nil
}

func OpenPostgresRollbackServingAck(ack *agentpb.BackingChangePostgresRollbackServingAck,
	request *agentpb.BackingChangePostgresRollbackServingReport,
) (PostgresRollbackServingReceipt, error) {
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAccepted(), request) {
		return PostgresRollbackServingReceipt{}, invalidBackingChangeDelivery()
	}
	endpoint, serving := ack.GetEndpointProof(), ack.GetServingProof()
	receipt := PostgresRollbackServingReceipt{
		Revision: ack.GetReceiptRevision(), RecordedAt: time.Unix(0, ack.GetRecordedAtUnixNano()).UTC(),
		EndpointProof: workexecution.Input{ID: endpoint.GetInputId(), SHA256: hex.EncodeToString(endpoint.GetSha256())},
		ServingProof:  workexecution.Input{ID: serving.GetInputId(), SHA256: hex.EncodeToString(serving.GetSha256())},
	}
	if !receipt.valid(request) {
		return PostgresRollbackServingReceipt{}, invalidBackingChangeDelivery()
	}
	return receipt, nil
}

func (receipt PostgresRollbackServingReceipt) valid(request *agentpb.BackingChangePostgresRollbackServingReport) bool {
	attempt, report, err := DecodePostgresRollbackServingReport(request, rollbackEchoIdentity(request.GetAttempt()))
	return err == nil && validPostgresRollbackAckRevision(report.StartedRevision, receipt.Revision) &&
		validPostgresRollbackProof(request.GetAttempt(), receipt.EndpointProof) &&
		validPostgresRollbackProof(
			request.GetAttempt(),
			receipt.ServingProof,
		) && receipt.EndpointProof != receipt.ServingProof &&
		receipt.EndpointProof != attempt.Input && receipt.ServingProof != attempt.Input &&
		postgresRollbackWireInstant(receipt.RecordedAt) && !receipt.RecordedAt.Before(report.ObservedAt) &&
		receipt.RecordedAt.Before(attempt.Deadline)
}

func (report PostgresRollbackServingReport) valid(earliest, deadline time.Time) bool {
	started := PostgresRollbackStartedReport{GrantRevision: report.StartedRevision, Original: report.Original,
		Candidate: report.Candidate, ObservedAt: report.ObservedAt}
	version, err := postgres16protocol.ParseServerVersion(report.ServerVersion)
	serviceBody, aliasPrefixed := strings.CutPrefix(report.StableAlias, "gp-svc-")
	service := string(ids.KindService) + "_" + strings.ToUpper(serviceBody)
	networkID, networkPrefixed := strings.CutPrefix(report.NetworkName, "gp_net_")
	network, networkErr := networkname.New(networkID)
	return started.valid(earliest, deadline) && aliasPrefixed && ids.Validate(ids.KindService, service) == nil &&
		backingendpoint.New(
			service,
		) == report.StableAlias && networkPrefixed && networkErr == nil && network == report.NetworkName &&
		report.Primary && err == nil && version == report.ServerVersion &&
		postgresRollbackWireInstant(report.PostmasterStartedAt) &&
		!report.PostmasterStartedAt.Before(report.Original.StartedAt.Truncate(time.Microsecond)) &&
		postgresRollbackWireInstant(report.CheckedAt) && !report.CheckedAt.Before(report.Original.StartedAt) &&
		!report.ObservedAt.Before(report.CheckedAt) && !report.ObservedAt.Before(report.PostmasterStartedAt)
}
