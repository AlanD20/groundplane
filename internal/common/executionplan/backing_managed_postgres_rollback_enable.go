package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRollbackEnableAdmission struct {
	Effect           backingchange.RollbackEffect
	Revision         int64
	AdmittedAt       time.Time
	Replay           bool
	OriginalArtifact []byte
	Takeover         *ManagedPostgresRollbackStartTakeoverScope
}

func EncodeManagedPostgresRollbackEnableRequest(
	attempt workexecution.Attempt,
	verificationRevision int64,
	verificationProof workexecution.Input,
) (
	*agentpb.BackingChangeManagedPostgresRollbackEnableRequest, error,
) {
	if !validManagedPostgresRollbackOriginalFenceScope(attempt, verificationRevision, verificationProof) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackEnableRequest{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), VerificationRevision: verificationRevision,
		VerificationProof: managedEndpointWireReference(verificationProof)}, nil
}

func OpenManagedPostgresRollbackEnableRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackEnableRequest,
	identity workexecution.Identity,
) (
	workexecution.Attempt, int64, workexecution.Input, error,
) {
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	attempt, err := openRunningManagedPostgresRollbackAttempt(
		wire.GetAttempt(),
		wire.GetAttemptStartedAtUnixNano(),
		identity,
	)
	if err != nil {
		return workexecution.Attempt{}, 0, workexecution.Input{}, err
	}
	proof := managedEndpointInput(wire.GetVerificationProof())
	if !validManagedPostgresRollbackOriginalFenceScope(attempt, wire.GetVerificationRevision(), proof) {
		return workexecution.Attempt{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, wire.GetVerificationRevision(), proof, nil
}

func EncodeManagedPostgresRollbackEnableGrant(request *agentpb.BackingChangeManagedPostgresRollbackEnableRequest,
	snapshot ManagedPostgresRollbackAssignment, admission ManagedPostgresRollbackEnableAdmission,
) (*agentpb.BackingChangeManagedPostgresRollbackEnableGrant, error) {
	if admission.Takeover != nil {
		return nil, invalidBackingChangeDelivery()
	}
	return encodeManagedPostgresRollbackEnableGrant(request, snapshot, admission)
}

func encodeManagedPostgresRollbackEnableGrant(request *agentpb.BackingChangeManagedPostgresRollbackEnableRequest,
	snapshot ManagedPostgresRollbackAssignment, admission ManagedPostgresRollbackEnableAdmission,
) (*agentpb.BackingChangeManagedPostgresRollbackEnableGrant, error) {
	attempt, revision, proof, err := OpenManagedPostgresRollbackEnableRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	if err != nil || !validManagedPostgresRollbackEnableGrant(attempt, snapshot, revision, proof, admission) {
		return nil, invalidBackingChangeDelivery()
	}
	effect := admission.Effect
	wire := &agentpb.BackingChangeManagedPostgresRollbackEnableGrant{Accepted: proto.CloneOf(request),
		Effect: &agentpb.BackingChangeManagedPostgresRollbackEnableEffect{
			Plan:           managedEndpointWireReference(effect.Plan),
			TargetRuntime:  managedEndpointWireReference(effect.Target.Runtime),
			TargetVolumeId: effect.Target.VolumeID,
			After:          managedEndpointWireReference(effect.After),
		},
		GrantRevision: admission.Revision, AdmittedAtUnixNano: admission.AdmittedAt.UnixNano(), Replay: admission.Replay,
		OriginalArtifact: bytes.Clone(admission.OriginalArtifact)}
	if admission.Takeover != nil {
		wire.Takeover = encodeManagedPostgresRollbackStartTakeoverScope(proto.CloneOf(request), *admission.Takeover)
	}
	return wire, nil
}

// OpenManagedPostgresRollbackEnableGrant checks the exact request, derived
// effect, sealed original and bounded admission. Artifact bytes are borrowed
// until the caller clears the grant.
func OpenManagedPostgresRollbackEnableGrant(
	wire *agentpb.BackingChangeManagedPostgresRollbackEnableGrant,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackEnableRequest,
	snapshot ManagedPostgresRollbackAssignment,
) (ManagedPostgresRollbackEnableAdmission, error) {
	if wire.GetTakeover() != nil {
		return ManagedPostgresRollbackEnableAdmission{}, invalidBackingChangeDelivery()
	}
	return openManagedPostgresRollbackEnableGrant(wire, expectedRequest, snapshot)
}

func openManagedPostgresRollbackEnableGrant(
	wire *agentpb.BackingChangeManagedPostgresRollbackEnableGrant,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackEnableRequest,
	snapshot ManagedPostgresRollbackAssignment,
) (ManagedPostgresRollbackEnableAdmission, error) {
	var zero ManagedPostgresRollbackEnableAdmission
	if wire == nil || len(wire.GetOriginalArtifact()) == 0 || len(wire.GetOriginalArtifact()) > MaximumPlanBytes ||
		RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedRequest) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, revision, proof, err := OpenManagedPostgresRollbackEnableRequest(
		expectedRequest,
		rollbackEchoIdentity(expectedRequest.GetAttempt()),
	)
	if err != nil {
		return zero, err
	}
	body := wire.GetEffect()
	effect := backingchange.RollbackEffect{
		Plan:     managedEndpointInput(body.GetPlan()),
		Sequence: 3,
		Step:     backingchange.EnableOriginal,
		Target: backingchange.RuntimeGeneration{
			Runtime:  managedEndpointInput(body.GetTargetRuntime()),
			VolumeID: body.GetTargetVolumeId(),
		},
		After: managedEndpointInput(body.GetAfter()),
	}
	admission := ManagedPostgresRollbackEnableAdmission{Effect: effect, Revision: wire.GetGrantRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		Replay: wire.GetReplay(), OriginalArtifact: wire.GetOriginalArtifact()}
	if takeover := wire.GetTakeover(); takeover != nil {
		_, scope, _, _, err := openManagedPostgresRollbackStartTakeoverScope(
			takeover,
			managedRollbackStartTakeoverActor(takeover),
		)
		if err != nil || !proto.Equal(takeover.GetOriginal(), expectedRequest) {
			return zero, invalidBackingChangeDelivery()
		}
		admission.Takeover = &scope
	}
	if !validManagedPostgresRollbackEnableGrant(attempt, snapshot, revision, proof, admission) {
		return zero, invalidBackingChangeDelivery()
	}
	return admission, nil
}

func ClearManagedPostgresRollbackEnableGrant(wire *agentpb.BackingChangeManagedPostgresRollbackEnableGrant) {
	if wire != nil {
		clear(wire.OriginalArtifact)
		wire.OriginalArtifact = nil
	}
}

// ManagedPostgresRollbackEnableEffect reconstructs the first two native
// receipts under the immutable rollback plan and derives its third effect.
func ManagedPostgresRollbackEnableEffect(
	snapshot ManagedPostgresRollbackAssignment,
) (backingchange.RollbackEffect, error) {
	progress, err := managedPostgresRollbackEnableProgress(snapshot)
	if err != nil {
		return backingchange.RollbackEffect{}, err
	}
	return *progress.Pending, nil
}

func managedPostgresRollbackEnableProgress(
	snapshot ManagedPostgresRollbackAssignment,
) (backingchange.RollbackCutover, error) {
	var zero backingchange.RollbackCutover
	progress := snapshot.Progress
	if snapshot.Fenced == nil || snapshot.OriginalVerified == nil ||
		snapshot.FenceRevision <= snapshot.Fenced.GrantRevision ||
		snapshot.OriginalVerificationRevision <= snapshot.FenceRevision ||
		snapshot.OriginalVerified.FenceRevision != snapshot.FenceRevision ||
		snapshot.OriginalVerified.FenceProof != snapshot.FenceProof ||
		snapshot.FenceProof == snapshot.OriginalVerificationProof ||
		snapshot.FenceProof.ID != progress.Plan.ID ||
		snapshot.OriginalVerificationProof.ID != progress.Plan.ID ||
		progress.Pending != nil ||
		len(progress.Receipts) != 0 ||
		snapshot.Plan.Mode != backingchange.Managed ||
		snapshot.Plan.Request.Reconciliation != (workexecution.Input{}) {
		return zero, invalidBackingChangeDelivery()
	}
	for _, proof := range []workexecution.Input{snapshot.FenceProof, snapshot.OriginalVerificationProof} {
		next, err := progress.Begin(snapshot.Plan)
		if err != nil {
			return zero, err
		}
		progress, err = next.Acknowledge(snapshot.Plan, backingchange.RollbackReceipt{
			Effect: *next.Pending, Observed: next.Pending.Target, Proof: proof,
		})
		if err != nil {
			return zero, err
		}
	}
	return progress.Begin(snapshot.Plan)
}

func validManagedPostgresRollbackEnableGrant(attempt workexecution.Attempt, snapshot ManagedPostgresRollbackAssignment,
	verificationRevision int64, verificationProof workexecution.Input, admission ManagedPostgresRollbackEnableAdmission,
) bool {
	if verificationRevision != snapshot.OriginalVerificationRevision ||
		verificationProof != snapshot.OriginalVerificationProof ||
		!validManagedPostgresRollbackEnableAdmission(attempt, snapshot, admission) {
		return false
	}
	return len(admission.OriginalArtifact) <= MaximumPlanBytes &&
		matchesManagedPostgresOriginalArtifact(admission.OriginalArtifact, snapshot.Original)
}

func validManagedPostgresRollbackEnableAdmission(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackEnableAdmission,
) bool {
	if scope := admission.Takeover; scope != nil {
		return admission.Replay &&
			validManagedPostgresRollbackStartTakeoverGrant(admission.Revision, admission.AdmittedAt, *scope) &&
			ValidateManagedPostgresRollbackStartTakeover(attempt, snapshot, admission.Effect, *scope) == nil
	}
	if snapshot.OriginalVerified == nil ||
		validateManagedPostgresRollbackOriginalObservation(attempt, snapshot, *snapshot.OriginalVerified) != nil {
		return false
	}
	effect, err := ManagedPostgresRollbackEnableEffect(snapshot)
	return err == nil && admission.Effect == effect &&
		validManagedPostgresRollbackFenceGrant(
			attempt,
			snapshot.OriginalVerificationRevision,
			admission.Revision,
			admission.AdmittedAt,
		) &&
		!admission.AdmittedAt.Before(snapshot.OriginalVerified.ObservedAt)
}

func validManagedPostgresRollbackStartTakeoverGrant(
	revision int64,
	admittedAt time.Time,
	scope ManagedPostgresRollbackStartTakeoverScope,
) bool {
	return revision > scope.Recovery.Revision && canonicalManagedPostgresRollbackInstant(admittedAt) &&
		!admittedAt.Before(scope.Recovery.AdmittedAt) && admittedAt.Before(scope.Recovery.ExpiresAt)
}
