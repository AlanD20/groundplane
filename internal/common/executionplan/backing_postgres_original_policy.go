package executionplan

import (
	"math"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedPostgresOriginalPolicyRequest struct {
	RunningRevision int64
	Original        PostgresRollbackStartedRuntime
	ObservedAt      time.Time
}

type InterruptedPostgresOriginalPolicyGrant struct {
	Request        InterruptedPostgresOriginalPolicyRequest
	Policy         backingchange.RestartPolicy
	ActionRevision int64
	GrantedAt      time.Time
	ExpiresAt      time.Time
	ReadbackOnly   bool
}

type InterruptedPostgresOriginalPolicyDelivery struct {
	Running           InterruptedPostgresOriginalRunning
	RunningRevision   int64
	RunningRecordedAt time.Time
	Issued            *InterruptedPostgresOriginalPolicyGrant
}

func openInterruptedPostgresOriginalPolicyDelivery(wire *agentpb.BackingChangePostgresOriginalPolicyDelivery,
	scope *agentpb.BackingChangePostgresOriginalRecoveryScope, authenticated workexecution.Identity,
	prior backingchange.DirectPredecessor, restart InterruptedPostgresOriginalRestartDelivery,
) (InterruptedPostgresOriginalPolicyDelivery, error) {
	var zero InterruptedPostgresOriginalPolicyDelivery
	if !proto.Equal(wire.GetRunning().GetScope(), scope) ||
		!validOriginalRecoveryEnabledPolicy(prior.Target.RestartPolicy) {
		return zero, invalidBackingChangeDelivery()
	}
	_, running, err := OpenInterruptedPostgresOriginalRunningReport(wire.GetRunning(), authenticated)
	original, fenced := running.Original, restart.Retired.Original
	if err != nil || wire.GetRunningRevision() <= running.StartRevision ||
		running.StartRevision != restart.Issued.StartRevision ||
		running.RetiredRevision != restart.RetiredRevision ||
		original.ContainerID != fenced.ContainerID ||
		original.Storage != fenced.Data ||
		original.LocalImageID != prior.Target.ImageID ||
		original.ArtifactSHA256 != prior.AppliedArtifactSHA256 ||
		original.StartedAt.Before(restart.Issued.AdmittedAt) ||
		original.StartedAt.After(restart.Issued.ExpiresAt) {
		return zero, invalidBackingChangeDelivery()
	}
	at := time.Unix(0, wire.GetRunningRecordedAtUnixNano()).UTC()
	if !postgresRollbackWireInstant(at) || at.Before(running.ObservedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	delivery := InterruptedPostgresOriginalPolicyDelivery{
		Running:           running,
		RunningRevision:   wire.GetRunningRevision(),
		RunningRecordedAt: at,
	}
	if issued := wire.GetIssued(); issued != nil {
		grant, err := OpenInterruptedPostgresOriginalPolicyGrant(issued, issued.GetAccepted(), authenticated)
		if err != nil || !grant.ReadbackOnly || !proto.Equal(issued.GetAccepted().GetScope(), scope) ||
			grant.Policy != prior.Target.RestartPolicy || grant.Request.RunningRevision != delivery.RunningRevision ||
			grant.Request.Original != original || grant.Request.ObservedAt.Before(at) {
			return zero, invalidBackingChangeDelivery()
		}
		delivery.Issued = &grant
	}
	return delivery, nil
}

func EncodeInterruptedPostgresOriginalPolicyRequest(scope *agentpb.BackingChangePostgresOriginalRecoveryScope,
	request InterruptedPostgresOriginalPolicyRequest,
) (*agentpb.BackingChangePostgresOriginalPolicyRequest, error) {
	original := request.Original
	if !postgresRollbackWireInstant(original.StartedAt) || !postgresRollbackWireInstant(request.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresOriginalPolicyRequest{Scope: proto.CloneOf(scope),
		RunningRevision: request.RunningRevision, CandidateAbsent: true, ObservedAtUnixNano: request.ObservedAt.UnixNano(),
		Original: &agentpb.BackingChangePostgresRollbackStartedRuntime{
			ContainerId: original.ContainerID, LocalImageId: original.LocalImageID, ArtifactSha256: original.ArtifactSHA256,
			NetworkId: original.NetworkID, EndpointId: original.EndpointID, Address: original.Address,
			StartedAtUnixNano: original.StartedAt.UnixNano(), DataDevice: original.Storage.Device, DataInode: original.Storage.Inode,
		},
	}
	if _, _, err := OpenInterruptedPostgresOriginalPolicyRequest(wire, postgresOriginalRecoveryReplacement(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresOriginalPolicyRequest(wire *agentpb.BackingChangePostgresOriginalPolicyRequest,
	authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, InterruptedPostgresOriginalPolicyRequest, error) {
	var noScope InterruptedPostgresOriginalRecoveryScope
	var noRequest InterruptedPostgresOriginalPolicyRequest
	if wire == nil || RejectUnknown(wire) != nil || wire.GetOriginal() == nil {
		return noScope, noRequest, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(wire.GetScope(), authenticated)
	if err != nil {
		return noScope, noRequest, err
	}
	proof := wire.GetOriginal()
	original := PostgresRollbackStartedRuntime{
		ContainerID: proof.GetContainerId(), LocalImageID: proof.GetLocalImageId(), ArtifactSHA256: proof.GetArtifactSha256(),
		NetworkID: proof.GetNetworkId(), EndpointID: proof.GetEndpointId(), Address: proof.GetAddress(),
		StartedAt: time.Unix(0, proof.GetStartedAtUnixNano()).UTC(),
		Storage:   backingchange.PostgresStorageIdentity{Device: proof.GetDataDevice(), Inode: proof.GetDataInode()},
	}
	address, addrErr := netip.ParseAddr(original.Address)
	at := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	if wire.GetRunningRevision() <= scope.StartDispatchRevision || !wire.GetCandidateAbsent() ||
		!original.Storage.Valid() || !validPostgresRollbackDigest(original.ContainerID) || !workloadimage.LocalIDValid(original.LocalImageID) ||
		!validPostgresRollbackDigest(original.ArtifactSHA256) || !validPostgresRollbackDigest(original.NetworkID) ||
		!validPostgresRollbackDigest(
			original.EndpointID,
		) || addrErr != nil || !address.IsGlobalUnicast() || address.Is4In6() ||
		address.Zone() != "" || address.String() != original.Address || !postgresRollbackWireInstant(original.StartedAt) ||
		!postgresRollbackWireInstant(
			at,
		) || !original.StartedAt.After(scope.DispatchAdmittedAt) || at.Before(original.StartedAt) {
		return noScope, noRequest, invalidBackingChangeDelivery()
	}
	return scope, InterruptedPostgresOriginalPolicyRequest{
		RunningRevision: wire.GetRunningRevision(),
		Original:        original,
		ObservedAt:      at,
	}, nil
}

func EncodeInterruptedPostgresOriginalPolicyGrant(request *agentpb.BackingChangePostgresOriginalPolicyRequest,
	revision int64, policy backingchange.RestartPolicy, grantedAt, expiresAt time.Time, readbackOnly bool,
) (*agentpb.BackingChangePostgresOriginalPolicyGrant, error) {
	if !validOriginalRecoveryEnabledPolicy(policy) || !postgresRollbackWireInstant(grantedAt) ||
		!postgresRollbackWireInstant(expiresAt) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresOriginalPolicyGrant{
		Accepted: proto.CloneOf(request), ActionRevision: revision, GrantedAtUnixNano: grantedAt.UnixNano(),
		Policy: policy.Name, MaximumRetryCount: int32(policy.MaximumRetryCount), ReadbackOnly: readbackOnly,
		ExpiresAtUnixNano: expiresAt.UnixNano(),
	}
	if _, err := OpenInterruptedPostgresOriginalPolicyGrant(wire, request, postgresOriginalRecoveryReplacement(request.GetScope())); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresOriginalPolicyGrant(wire *agentpb.BackingChangePostgresOriginalPolicyGrant,
	expected *agentpb.BackingChangePostgresOriginalPolicyRequest, authenticated workexecution.Identity,
) (InterruptedPostgresOriginalPolicyGrant, error) {
	var zero InterruptedPostgresOriginalPolicyGrant
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expected) {
		return zero, invalidBackingChangeDelivery()
	}
	_, request, err := OpenInterruptedPostgresOriginalPolicyRequest(expected, authenticated)
	policy := backingchange.RestartPolicy{Name: wire.GetPolicy(), MaximumRetryCount: int(wire.GetMaximumRetryCount())}
	at := time.Unix(0, wire.GetGrantedAtUnixNano()).UTC()
	expires := time.Unix(0, wire.GetExpiresAtUnixNano()).UTC()
	if err != nil || wire.GetActionRevision() <= request.RunningRevision ||
		!validOriginalRecoveryEnabledPolicy(policy) ||
		!postgresRollbackWireInstant(at) ||
		at.Before(request.ObservedAt) ||
		!postgresRollbackWireInstant(expires) ||
		!expires.After(at) {
		return zero, invalidBackingChangeDelivery()
	}
	return InterruptedPostgresOriginalPolicyGrant{Request: request, ActionRevision: wire.GetActionRevision(),
		Policy: policy, GrantedAt: at, ExpiresAt: expires, ReadbackOnly: wire.GetReadbackOnly()}, nil
}

func validOriginalRecoveryEnabledPolicy(policy backingchange.RestartPolicy) bool {
	switch policy.Name {
	case "always", "unless-stopped":
		return policy.MaximumRetryCount == 0
	case "on-failure":
		return policy.MaximumRetryCount >= 0 && policy.MaximumRetryCount <= math.MaxInt32
	default:
		return false
	}
}

func EncodeInterruptedPostgresOriginalPolicyReport(observation *agentpb.BackingChangePostgresOriginalPolicyRequest,
	actionRevision int64, policy backingchange.RestartPolicy,
) (*agentpb.BackingChangePostgresOriginalPolicyReport, error) {
	if !validOriginalRecoveryEnabledPolicy(policy) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresOriginalPolicyReport{Observation: proto.CloneOf(observation),
		ActionRevision: actionRevision, Policy: policy.Name, MaximumRetryCount: int32(policy.MaximumRetryCount)}
	if _, _, _, err := OpenInterruptedPostgresOriginalPolicyReport(wire,
		postgresOriginalRecoveryReplacement(observation.GetScope())); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresOriginalPolicyReport(
	wire *agentpb.BackingChangePostgresOriginalPolicyReport,
	authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, InterruptedPostgresOriginalPolicyRequest, backingchange.RestartPolicy, error) {
	var noScope InterruptedPostgresOriginalRecoveryScope
	var noRequest InterruptedPostgresOriginalPolicyRequest
	var noPolicy backingchange.RestartPolicy
	if wire == nil || RejectUnknown(wire) != nil {
		return noScope, noRequest, noPolicy, invalidBackingChangeDelivery()
	}
	scope, observed, err := OpenInterruptedPostgresOriginalPolicyRequest(wire.GetObservation(), authenticated)
	policy := backingchange.RestartPolicy{Name: wire.GetPolicy(), MaximumRetryCount: int(wire.GetMaximumRetryCount())}
	if err != nil || wire.GetActionRevision() <= observed.RunningRevision ||
		!validOriginalRecoveryEnabledPolicy(policy) {
		return noScope, noRequest, noPolicy, invalidBackingChangeDelivery()
	}
	return scope, observed, policy, nil
}

func EncodeInterruptedPostgresOriginalPolicyAck(report *agentpb.BackingChangePostgresOriginalPolicyReport,
	revision int64,
) (*agentpb.BackingChangePostgresOriginalPolicyAck, error) {
	scope := report.GetObservation().GetScope()
	if _, _, _, err := OpenInterruptedPostgresOriginalPolicyReport(report, postgresOriginalRecoveryReplacement(scope)); err != nil ||
		revision <= report.GetActionRevision() {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresOriginalPolicyAck{Scope: proto.CloneOf(scope),
		ActionRevision: report.GetActionRevision(), ReceiptRevision: revision}, nil
}

func OpenInterruptedPostgresOriginalPolicyAck(
	ack *agentpb.BackingChangePostgresOriginalPolicyAck,
	expected *agentpb.BackingChangePostgresOriginalRecoveryScope,
	authenticated workexecution.Identity,
	actionRevision int64,
) (int64, error) {
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetScope(), expected) ||
		ack.GetActionRevision() != actionRevision {
		return 0, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(expected, authenticated)
	if err != nil || actionRevision <= scope.StartDispatchRevision || ack.GetReceiptRevision() <= actionRevision {
		return 0, invalidBackingChangeDelivery()
	}
	return ack.GetReceiptRevision(), nil
}
