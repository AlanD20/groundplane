package executionplan

import (
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedPostgresOriginalRunning struct {
	RetiredRevision     int64
	StartRevision       int64
	Original            PostgresRollbackStartedRuntime
	StableAlias         string
	NetworkName         string
	ServerVersion       string
	PostmasterStartedAt time.Time
	ObservedAt          time.Time
}

func EncodeInterruptedPostgresOriginalRunningReport(scope *agentpb.BackingChangePostgresOriginalRecoveryScope,
	running InterruptedPostgresOriginalRunning,
) (*agentpb.BackingChangePostgresOriginalRunningReport, error) {
	original := running.Original
	if !postgresRollbackWireInstant(original.StartedAt) || !postgresRollbackWireInstant(running.PostmasterStartedAt) ||
		!postgresRollbackWireInstant(running.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresOriginalRunningReport{Scope: proto.CloneOf(scope),
		RetiredRevision: running.RetiredRevision, StartRevision: running.StartRevision,
		Original: &agentpb.BackingChangePostgresRollbackStartedRuntime{
			ContainerId: original.ContainerID, LocalImageId: original.LocalImageID, ArtifactSha256: original.ArtifactSHA256,
			NetworkId: original.NetworkID, EndpointId: original.EndpointID, Address: original.Address,
			StartedAtUnixNano: original.StartedAt.UnixNano(), DataDevice: original.Storage.Device, DataInode: original.Storage.Inode,
		},
		StableAlias: running.StableAlias, NetworkName: running.NetworkName, ServerVersion: running.ServerVersion,
		PostmasterStartedAtUnixNano: running.PostmasterStartedAt.UnixNano(), ObservedAtUnixNano: running.ObservedAt.UnixNano(),
		CandidateAbsent: true, ServingPrimary: true, RestartDisabled: true}
	if _, _, err := OpenInterruptedPostgresOriginalRunningReport(wire, postgresOriginalRecoveryReplacement(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresOriginalRunningReport(wire *agentpb.BackingChangePostgresOriginalRunningReport,
	authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, InterruptedPostgresOriginalRunning, error) {
	var noScope InterruptedPostgresOriginalRecoveryScope
	var noRunning InterruptedPostgresOriginalRunning
	if wire == nil || RejectUnknown(wire) != nil || wire.GetOriginal() == nil {
		return noScope, noRunning, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(wire.GetScope(), authenticated)
	if err != nil {
		return noScope, noRunning, err
	}
	proof := wire.GetOriginal()
	original := PostgresRollbackStartedRuntime{
		ContainerID: proof.GetContainerId(), LocalImageID: proof.GetLocalImageId(), ArtifactSHA256: proof.GetArtifactSha256(),
		NetworkID: proof.GetNetworkId(), EndpointID: proof.GetEndpointId(), Address: proof.GetAddress(),
		StartedAt: time.Unix(0, proof.GetStartedAtUnixNano()).UTC(),
		Storage:   backingchange.PostgresStorageIdentity{Device: proof.GetDataDevice(), Inode: proof.GetDataInode()},
	}
	address, addrErr := netip.ParseAddr(original.Address)
	version, versionErr := postgres16protocol.ParseServerVersion(wire.GetServerVersion())
	postmaster := time.Unix(0, wire.GetPostmasterStartedAtUnixNano()).UTC()
	observed := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	if wire.GetRetiredRevision() <= scope.StartDispatchRevision ||
		wire.GetStartRevision() <= wire.GetRetiredRevision() ||
		!wire.GetCandidateAbsent() ||
		!wire.GetServingPrimary() ||
		!wire.GetRestartDisabled() ||
		!original.Storage.Valid() ||
		!validPostgresRollbackDigest(original.ContainerID) ||
		!workloadimage.LocalIDValid(original.LocalImageID) ||
		!validPostgresRollbackDigest(original.ArtifactSHA256) ||
		!validPostgresRollbackDigest(original.NetworkID) ||
		!validPostgresRollbackDigest(original.EndpointID) ||
		addrErr != nil ||
		!address.IsGlobalUnicast() ||
		address.Is4In6() ||
		address.Zone() != "" ||
		address.String() != original.Address ||
		versionErr != nil ||
		version != wire.GetServerVersion() ||
		wire.GetStableAlias() == "" ||
		wire.GetNetworkName() == "" ||
		!postgresRollbackWireInstant(original.StartedAt) ||
		!postgresRollbackWireInstant(postmaster) ||
		!postgresRollbackWireInstant(observed) ||
		!original.StartedAt.After(scope.DispatchAdmittedAt) ||
		postmaster.Before(original.StartedAt.Truncate(time.Microsecond)) ||
		observed.Before(original.StartedAt) ||
		observed.Before(postmaster) {
		return noScope, noRunning, invalidBackingChangeDelivery()
	}
	return scope, InterruptedPostgresOriginalRunning{
		RetiredRevision: wire.GetRetiredRevision(), StartRevision: wire.GetStartRevision(), Original: original,
		StableAlias: wire.GetStableAlias(), NetworkName: wire.GetNetworkName(), ServerVersion: version,
		PostmasterStartedAt: postmaster, ObservedAt: observed,
	}, nil
}

func EncodeInterruptedPostgresOriginalRunningAck(report *agentpb.BackingChangePostgresOriginalRunningReport,
	revision int64, recordedAt time.Time,
) (*agentpb.BackingChangePostgresOriginalRunningAck, error) {
	scope := report.GetScope()
	_, running, err := OpenInterruptedPostgresOriginalRunningReport(report, postgresOriginalRecoveryReplacement(scope))
	if err != nil || revision <= running.StartRevision || !postgresRollbackWireInstant(recordedAt) ||
		recordedAt.Before(running.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresOriginalRunningAck{
		Scope: proto.CloneOf(scope), StartRevision: running.StartRevision, RunningRevision: revision,
		RunningRecordedAtUnixNano: recordedAt.UnixNano(),
	}, nil
}

func OpenInterruptedPostgresOriginalRunningAck(
	ack *agentpb.BackingChangePostgresOriginalRunningAck,
	expected *agentpb.BackingChangePostgresOriginalRecoveryScope,
	authenticated workexecution.Identity,
	startRevision int64,
) (int64, error) {
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetScope(), expected) ||
		ack.GetStartRevision() != startRevision {
		return 0, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(expected, authenticated)
	recorded := time.Unix(0, ack.GetRunningRecordedAtUnixNano()).UTC()
	if err != nil || startRevision <= scope.StartDispatchRevision || ack.GetRunningRevision() <= startRevision ||
		!postgresRollbackWireInstant(recorded) || recorded.Before(scope.DispatchAdmittedAt) {
		return 0, invalidBackingChangeDelivery()
	}
	return ack.GetRunningRevision(), nil
}
