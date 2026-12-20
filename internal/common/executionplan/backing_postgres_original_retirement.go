package executionplan

import (
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedPostgresOriginalRetirementGrant struct {
	InspectionRevision     int64
	RetirementRevision     int64
	GrantedAt              time.Time
	Dispatch               bool
	CandidateRestartPolicy string
	ObservedAt             time.Time
}

type InterruptedPostgresOriginalRetired struct {
	Original  PostgresOriginalRecoveryFence
	Candidate DormantPostgresRetirementReadback
}

func EncodeInterruptedPostgresOriginalRetirementGrant(
	grant InterruptedPostgresOriginalRetirementGrant,
) *agentpb.BackingChangePostgresOriginalRetirementGrant {
	return &agentpb.BackingChangePostgresOriginalRetirementGrant{
		InspectionRevision: grant.InspectionRevision, RetirementRevision: grant.RetirementRevision,
		GrantedAtUnixNano: grant.GrantedAt.UnixNano(), Dispatch: grant.Dispatch,
		CandidateRestartPolicy: grant.CandidateRestartPolicy, ObservedAtUnixNano: grant.ObservedAt.UnixNano(),
	}
}

func OpenInterruptedPostgresOriginalRetirementGrant(
	wire *agentpb.BackingChangePostgresOriginalRetirementGrant, scope InterruptedPostgresOriginalRecoveryScope,
) (InterruptedPostgresOriginalRetirementGrant, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return InterruptedPostgresOriginalRetirementGrant{}, invalidBackingChangeDelivery()
	}
	grant := InterruptedPostgresOriginalRetirementGrant{
		InspectionRevision: wire.GetInspectionRevision(), RetirementRevision: wire.GetRetirementRevision(),
		GrantedAt: time.Unix(0, wire.GetGrantedAtUnixNano()).UTC(), Dispatch: wire.GetDispatch(),
		CandidateRestartPolicy: wire.GetCandidateRestartPolicy(), ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
	}
	if grant.InspectionRevision <= scope.StartDispatchRevision ||
		grant.RetirementRevision <= grant.InspectionRevision ||
		!postgresRollbackWireInstant(grant.GrantedAt) ||
		!postgresRollbackWireInstant(grant.ObservedAt) ||
		grant.ObservedAt.Before(scope.DispatchAdmittedAt) ||
		grant.GrantedAt.Before(grant.ObservedAt) ||
		(grant.CandidateRestartPolicy != "no" && grant.CandidateRestartPolicy != "unless-stopped") {
		return InterruptedPostgresOriginalRetirementGrant{}, invalidBackingChangeDelivery()
	}
	return grant, nil
}

func EncodeInterruptedPostgresOriginalRetiredReport(
	scope *agentpb.BackingChangePostgresOriginalRecoveryScope, grant InterruptedPostgresOriginalRetirementGrant,
	readback InterruptedPostgresOriginalRetired,
) (*agentpb.BackingChangePostgresOriginalRetiredReport, error) {
	candidate := readback.Candidate
	if candidate.VerifiedRevision != grant.InspectionRevision ||
		candidate.CleanupRevision != grant.RetirementRevision ||
		candidate.ForwardAttemptID != scope.GetForward().GetAttemptId() ||
		!postgresRollbackWireInstant(candidate.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	// A receipt carries the committed grant reference. It claims no dispatch.
	grant.Dispatch = false
	wire := &agentpb.BackingChangePostgresOriginalRetiredReport{Scope: proto.CloneOf(scope),
		Grant: EncodeInterruptedPostgresOriginalRetirementGrant(
			grant,
		), Original: encodePostgresOriginalRecoveryFence(readback.Original),
		CandidateContainerId: candidate.ContainerID, CandidateVolumeId: candidate.VolumeID, CandidateDockerName: candidate.DockerName,
		CandidateDevice: candidate.Device, CandidateInode: candidate.Inode, ObservedAtUnixNano: candidate.ObservedAt.UnixNano()}
	if _, _, err := OpenInterruptedPostgresOriginalRetiredReport(wire, postgresOriginalRecoveryReplacement(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresOriginalRetiredReport(
	wire *agentpb.BackingChangePostgresOriginalRetiredReport, authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, InterruptedPostgresOriginalRetired, error) {
	var noScope InterruptedPostgresOriginalRecoveryScope
	var noObservation InterruptedPostgresOriginalRetired
	if wire == nil || RejectUnknown(wire) != nil {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(wire.GetScope(), authenticated)
	if err != nil {
		return noScope, noObservation, err
	}
	grant, err := OpenInterruptedPostgresOriginalRetirementGrant(wire.GetGrant(), scope)
	if err != nil || grant.Dispatch {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	original, err := decodePostgresOriginalRecoveryFence(wire.GetOriginal())
	if err != nil {
		return noScope, noObservation, err
	}
	candidate := DormantPostgresRetirementReadback{
		ForwardAttemptID: scope.Forward.ID, VerifiedRevision: grant.InspectionRevision, CleanupRevision: grant.RetirementRevision,
		ContainerID: wire.GetCandidateContainerId(), VolumeID: wire.GetCandidateVolumeId(), DockerName: wire.GetCandidateDockerName(),
		Device: wire.GetCandidateDevice(), Inode: wire.GetCandidateInode(), ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
	}
	if !backupCheckpointHexID(candidate.ContainerID) || candidate.ContainerID == original.ContainerID ||
		ids.Validate(
			ids.KindVolume,
			candidate.VolumeID,
		) != nil || candidate.DockerName != "gp_vol_"+strings.ToLower(candidate.VolumeID) ||
		candidate.Device == 0 || candidate.Inode == 0 || !postgresRollbackWireInstant(candidate.ObservedAt) ||
		candidate.ObservedAt.Before(grant.GrantedAt) || original.FinishedAt.After(scope.DispatchAdmittedAt) ||
		original.Data == (backingchange.PostgresStorageIdentity{Device: candidate.Device, Inode: candidate.Inode}) {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	return scope, InterruptedPostgresOriginalRetired{Original: original, Candidate: candidate}, nil
}

func EncodeInterruptedPostgresOriginalRetiredAck(report *agentpb.BackingChangePostgresOriginalRetiredReport,
	receipt int64,
) (*agentpb.BackingChangePostgresOriginalRetiredAck, error) {
	scope := report.GetScope()
	_, observation, err := OpenInterruptedPostgresOriginalRetiredReport(
		report,
		postgresOriginalRecoveryReplacement(scope),
	)
	if err != nil || receipt <= observation.Candidate.CleanupRevision {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresOriginalRetiredAck{Scope: proto.CloneOf(scope),
		RetirementRevision: observation.Candidate.CleanupRevision, ReceiptRevision: receipt}, nil
}

func OpenInterruptedPostgresOriginalRetiredAck(
	ack *agentpb.BackingChangePostgresOriginalRetiredAck,
	expected *agentpb.BackingChangePostgresOriginalRecoveryScope,
	authenticated workexecution.Identity,
	retirementRevision int64,
) (int64, error) {
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetScope(), expected) ||
		ack.GetRetirementRevision() != retirementRevision {
		return 0, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(expected, authenticated)
	if err != nil || retirementRevision <= scope.StartDispatchRevision ||
		ack.GetReceiptRevision() <= retirementRevision {
		return 0, invalidBackingChangeDelivery()
	}
	return ack.GetReceiptRevision(), nil
}
