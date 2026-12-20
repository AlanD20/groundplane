package executionplan

import (
	"bytes"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationDisconnectPreparation struct {
	Intent  backingchange.PostgresReplicationWriterFenceIntent
	Standby backingchange.PostgresReplicationVerifiedStandby
}

type PostgresReplicationCutoverReply struct {
	Revision                  int64
	Evidence                  workexecution.Input
	Preparation               *PostgresReplicationDisconnectPreparation
	Grant                     *backingchange.PostgresReplicationWriterFenceGrant
	Observation               *backingchange.PostgresReplicationWriterFenceObservation
	RestartExclusion          *backingchange.PostgresReplicationWriterRestartExclusion
	DrainGrant                *backingchange.PostgresReplicationWriterDrainGrant
	Drain                     *backingchange.PostgresReplicationWriterDrainObservation
	PromotionPreparation      *backingchange.PostgresReplicationPrivatePromotionIntent
	PromotionGrant            *backingchange.PostgresReplicationPrivatePromotionGrant
	Promotion                 *backingchange.PostgresReplicationPrivatePromotionObservation
	ShutdownGrant             *backingchange.PostgresReplicationPrivateShutdownGrant
	Shutdown                  *backingchange.PostgresReplicationPrivateShutdownObservation
	StorageTransferGrant      *backingchange.PostgresReplicationStorageTransferGrant
	StorageTransfer           *backingchange.PostgresReplicationStorageTransferObservation
	ServingCreateGrant        *PostgresReplicationServingCreateGrant
	ServingCreated            *PostgresReplicationServingCreated
	ServingCreateStorageGrant *backingchange.PostgresReplicationStorageTransferGrant
	ServingCreateStorage      *backingchange.PostgresReplicationStorageTransferObservation
	ServingStartGrant         *PostgresReplicationServingStartGrant
	ServingStarted            *PostgresReplicationServingStarted
	ServingEnabled            *backingchange.Receipt
	DirectEndpoint            *PostgresReplicationDirectEndpointObservation
	DirectEndpointReceipt     *backingchange.Receipt
	OriginalRetirementGrant   *PostgresReplicationOriginalRetirementGrant
	OriginalRetirementAbsent  bool
	OriginalRetired           *PostgresReplicationOriginalRetired
	ReplacementRestartGrant   *PostgresReplicationReplacementRestartGrant
	ReplacementRestartAbsent  bool
	ReplacementRestarted      *PostgresReplicationReplacementRestarted
	Cutoff                    *PostgresReplicationWALProof
}

func EncodePostgresReplicationCutoverReply(
	request *agentpb.BackingChangePostgresReplicationCutoverRequest,
	authenticated workexecution.Identity,
	reply PostgresReplicationCutoverReply,
) (*agentpb.BackingChangePostgresReplicationCutoverReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationCutoverReply{
		Accepted: proto.CloneOf(request),
		Revision: reply.Revision,
	}
	if reply.Evidence != (workexecution.Input{}) {
		wire.Evidence = managedEndpointWireReference(reply.Evidence)
	}
	switch {
	case reply.RestartExclusion != nil:
		if err := encodePostgresRestartExclusionResult(wire, reply); err != nil {
			return nil, err
		}
	case reply.ReplacementRestartGrant != nil || reply.ReplacementRestartAbsent || reply.ReplacementRestarted != nil:
		if err := encodePostgresReplacementRestartResult(wire, reply); err != nil {
			return nil, err
		}
	case reply.OriginalRetirementGrant != nil || reply.OriginalRetirementAbsent || reply.OriginalRetired != nil:
		if err := encodePostgresOriginalRetirementResult(wire, reply); err != nil {
			return nil, err
		}
	case reply.DirectEndpoint != nil || reply.DirectEndpointReceipt != nil:
		if err := encodePostgresDirectEndpointResult(wire, reply); err != nil {
			return nil, err
		}
	case reply.ServingEnabled != nil:
		if err := encodePostgresServingEnabledResult(wire, reply); err != nil {
			return nil, err
		}
	case reply.ServingStartGrant != nil || reply.ServingStarted != nil:
		if err := encodePostgresServingStartResult(wire, reply); err != nil {
			return nil, err
		}
	case reply.ServingCreateGrant != nil || reply.ServingCreated != nil || reply.ServingCreateStorageGrant != nil || reply.ServingCreateStorage != nil:
		if err := encodePostgresServingCreateResult(wire, reply); err != nil {
			return nil, err
		}
	case reply.StorageTransferGrant != nil || reply.StorageTransfer != nil:
		if err := encodePostgresStorageTransferResult(wire, reply); err != nil {
			return nil, err
		}
	case reply.ShutdownGrant != nil || reply.Shutdown != nil:
		if err := encodePostgresPrivateShutdownResult(wire, reply); err != nil {
			return nil, err
		}
	case reply.Preparation != nil:
		raw, err := json.Marshal(reply.Preparation)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_DisconnectPreparation{
			DisconnectPreparation: raw,
		}
	case reply.Grant != nil:
		raw, err := json.Marshal(reply.Grant)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_DisconnectGrant{DisconnectGrant: raw}
	case reply.Observation != nil:
		raw, err := json.Marshal(reply.Observation)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_DisconnectObservation{
			DisconnectObservation: raw,
		}
	case reply.DrainGrant != nil:
		raw, err := json.Marshal(reply.DrainGrant)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_DrainGrant{DrainGrant: raw}
	case reply.Drain != nil:
		raw, err := json.Marshal(reply.Drain)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_DrainObservation{DrainObservation: raw}
	case reply.Cutoff != nil:
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_Cutoff{
			Cutoff: encodePostgresWALProof(*reply.Cutoff),
		}
	case reply.PromotionPreparation != nil:
		raw, err := json.Marshal(reply.PromotionPreparation)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_PrivatePromotionPreparation{
			PrivatePromotionPreparation: raw,
		}
	case reply.PromotionGrant != nil:
		raw, err := json.Marshal(reply.PromotionGrant)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_PrivatePromotionGrant{
			PrivatePromotionGrant: raw,
		}
	case reply.Promotion != nil:
		raw, err := json.Marshal(reply.Promotion)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_PrivatePromotionObservation{
			PrivatePromotionObservation: raw,
		}
	default:
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_ReplayRecorded{ReplayRecorded: true}
	}
	if _, err := OpenPostgresReplicationCutoverReply(wire, request, authenticated); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenPostgresReplicationCutoverReply(wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	expected *agentpb.BackingChangePostgresReplicationCutoverRequest, authenticated workexecution.Identity,
) (PostgresReplicationCutoverReply, error) {
	var zero PostgresReplicationCutoverReply
	if expected == nil || RejectUnknown(wire) != nil || !proto.Equal(expected, wire.GetAccepted()) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, request, err := OpenPostgresReplicationCutoverRequest(expected, authenticated)
	if err != nil {
		return zero, err
	}
	reply := PostgresReplicationCutoverReply{
		Revision: wire.GetRevision(),
		Evidence: managedEndpointInput(wire.GetEvidence()),
	}
	if err := decodePostgresCutoverReplyResult(wire, attempt, request, &reply); err != nil {
		return zero, err
	}
	return reply, nil
}

func decodePostgresCutoverReplyResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
	reply *PostgresReplicationCutoverReply,
) error {
	revision := reply.Revision
	switch request.Action {
	case PreparePostgresDisconnect:
		p := new(PostgresReplicationDisconnectPreparation)
		if decodePostgresBridgeCanonical(wire.GetDisconnectPreparation(), p) != nil ||
			revision != request.FenceRevision || wire.GetEvidence() != nil ||
			!validPostgresCutoverIntent(p.Intent, attempt, request.FenceRevision) ||
			p.Standby.AttemptID != attempt.ID || p.Intent.Validate(p.Standby) != nil {
			return invalidBackingChangeDelivery()
		}
		reply.Preparation = p
	case AdmitPostgresDisconnect, LookupPostgresDisconnect:
		grant := new(backingchange.PostgresReplicationWriterFenceGrant)
		if decodePostgresBridgeCanonical(wire.GetDisconnectGrant(), grant) != nil || wire.GetEvidence() != nil ||
			revision != grant.Revision || !validPostgresCutoverGrant(*grant, attempt, request) {
			return invalidBackingChangeDelivery()
		}
		reply.Grant = grant
	case RecordPostgresRestartExclusion, LookupPostgresRestartExclusion:
		return decodePostgresRestartExclusionResult(wire, attempt, request, reply)
	case RecordPostgresIsolation, LookupPostgresIsolation:
		o := new(backingchange.PostgresReplicationWriterFenceObservation)
		if decodePostgresBridgeCanonical(wire.GetDisconnectObservation(), o) != nil {
			return invalidBackingChangeDelivery()
		}
		proof, err := o.Reference()
		if err != nil || proof != reply.Evidence ||
			!validPostgresCutoverIntent(o.Intent, attempt, request.FenceRevision) ||
			revision <= o.GrantRevision ||
			!validPostgresBridgeWireInstant(o.ObservedAt, *attempt.StartedAt, attempt.Deadline) ||
			request.Observation != nil && *request.Observation != *o {
			return invalidBackingChangeDelivery()
		}
		reply.Observation = o
	case AdmitPostgresDrain, LookupPostgresDrainGrant:
		grant := new(backingchange.PostgresReplicationWriterDrainGrant)
		if decodeBoundedPostgresCanonical(wire.GetDrainGrant(), grant, maxPostgresDrainWireBytes) != nil ||
			wire.GetEvidence() != nil || revision != grant.Revision || !validPostgresCutoverDrainGrant(*grant, attempt, request) {
			return invalidBackingChangeDelivery()
		}
		reply.DrainGrant = grant
	case RecordPostgresDrain, LookupPostgresDrain:
		o := new(backingchange.PostgresReplicationWriterDrainObservation)
		if decodePostgresBridgeCanonical(wire.GetDrainObservation(), o) != nil {
			return invalidBackingChangeDelivery()
		}
		proof, err := o.Reference()
		if err != nil || proof != reply.Evidence ||
			!validPostgresCutoverIntent(o.Intent.Fence, attempt, request.FenceRevision) ||
			revision <= max(o.Intent.IsolationRevision, o.GrantRevision) ||
			!validPostgresBridgeWireInstant(o.ObservedAt, *attempt.StartedAt, attempt.Deadline) ||
			request.DrainObservation != nil && *request.DrainObservation != *o {
			return invalidBackingChangeDelivery()
		}
		reply.Drain = o
	case RecordPostgresWALCutoff, LookupPostgresWALCutoff:
		proof := decodePostgresWALProof(wire.GetCutoff())
		if !validPostgresWALProof(*proof, request.FenceRevision, attempt) || revision <= proof.PriorRevision ||
			reply.Evidence != proof.Reference || request.WAL != nil && !samePostgresWALProof(*proof, *request.WAL) {
			return invalidBackingChangeDelivery()
		}
		reply.Cutoff = proof
	case RecordPostgresStandbyReplay, LookupPostgresStandbyReplay:
		if !wire.GetReplayRecorded() || revision <= request.ReplayGrantRevision ||
			reply.Evidence.Validate() != nil || request.WAL != nil && reply.Evidence != request.WAL.Reference {
			return invalidBackingChangeDelivery()
		}
	case PreparePostgresPrivatePromotion:
		intent := new(backingchange.PostgresReplicationPrivatePromotionIntent)
		if decodePostgresBridgeCanonical(wire.GetPrivatePromotionPreparation(), intent) != nil ||
			revision != intent.EnableRevision || wire.GetEvidence() != nil || !validWirePostgresPrivatePromotionIntent(*intent, attempt, request) {
			return invalidBackingChangeDelivery()
		}
		reply.PromotionPreparation = intent
	case AdmitPostgresPrivatePromotion, LookupPostgresPrivatePromotionGrant:
		grant := new(backingchange.PostgresReplicationPrivatePromotionGrant)
		if decodePostgresBridgeCanonical(wire.GetPrivatePromotionGrant(), grant) != nil || wire.GetEvidence() != nil ||
			revision != grant.Revision || !validWirePostgresPrivatePromotionGrant(*grant, attempt, request) {
			return invalidBackingChangeDelivery()
		}
		reply.PromotionGrant = grant
	case RecordPostgresPrivatePromotion, LookupPostgresPrivatePromotion:
		o := new(backingchange.PostgresReplicationPrivatePromotionObservation)
		if decodePostgresBridgeCanonical(wire.GetPrivatePromotionObservation(), o) != nil {
			return invalidBackingChangeDelivery()
		}
		proof, err := o.Reference()
		if err != nil || proof != reply.Evidence || revision <= o.GrantRevision ||
			!validWirePostgresPrivatePromotionIntent(o.Intent, attempt, request) ||
			!validPostgresBridgeWireInstant(o.ObservedAt, *attempt.StartedAt, attempt.Deadline) ||
			request.PromotionObservation != nil && *request.PromotionObservation != *o {
			return invalidBackingChangeDelivery()
		}
		reply.Promotion = o
	case AdmitPostgresPrivateShutdown,
		LookupPostgresPrivateShutdownGrant,
		RecordPostgresPrivateShutdown,
		LookupPostgresPrivateShutdown:
		return decodePostgresPrivateShutdownResult(wire, attempt, request, reply)
	case AdmitPostgresStorageTransfer,
		LookupPostgresStorageTransferGrant,
		RecordPostgresStorageTransfer,
		LookupPostgresStorageTransfer:
		return decodePostgresStorageTransferResult(wire, attempt, request, reply)
	case AdmitPostgresServingCreate,
		LookupPostgresServingCreateGrant,
		RecordPostgresServingCreated,
		LookupPostgresServingCreated:
		return decodePostgresServingCreateResult(wire, attempt, request, reply)
	case AdmitPostgresServingStart,
		LookupPostgresServingStartGrant,
		RecordPostgresServingStarted,
		LookupPostgresServingStarted:
		return decodePostgresServingStartResult(wire, attempt, request, reply)
	case CommitPostgresServingEnable:
		return decodePostgresServingEnabledResult(wire, attempt, request, reply)
	case RecordPostgresDirectEndpoint, LookupPostgresDirectEndpoint:
		return decodePostgresDirectEndpointResult(wire, attempt, request, reply)
	case AdmitPostgresOriginalRetirement,
		LookupPostgresOriginalRetirementGrant,
		RecordPostgresOriginalRetired,
		LookupPostgresOriginalRetired:
		return decodePostgresOriginalRetirementResult(wire, attempt, request, reply)
	case AdmitPostgresReplacementRestart,
		LookupPostgresReplacementRestartGrant,
		RecordPostgresReplacementRestarted,
		LookupPostgresReplacementRestarted:
		return decodePostgresReplacementRestartResult(wire, attempt, request, reply)
	default:
		return invalidBackingChangeDelivery()
	}
	return nil
}

func validWirePostgresPrivatePromotionGrant(
	grant backingchange.PostgresReplicationPrivatePromotionGrant,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	p := grant.Preflight
	return p.Validate() == nil && grant.Revision > p.Intent.EnableRevision &&
		validWirePostgresPrivatePromotionIntent(p.Intent, attempt, request) &&
		validPostgresBridgeWireInstant(p.ObservedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(grant.AdmittedAt, p.ObservedAt, attempt.Deadline) &&
		grant.ExpiresAt.After(grant.AdmittedAt) && !grant.ExpiresAt.After(attempt.Deadline) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationPrivatePromotionWindow &&
		(request.PromotionPreflight == nil && grant.Replay || request.PromotionPreflight != nil && p == *request.PromotionPreflight)
}

func validPostgresCutoverGrant(grant backingchange.PostgresReplicationWriterFenceGrant, attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	return grant.Revision > request.FenceRevision && grant.Preflight.ExactlyReviewedEndpoints &&
		validPostgresCutoverIntent(grant.Preflight.Intent, attempt, request.FenceRevision) &&
		validPostgresBridgeWireInstant(grant.Preflight.ObservedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(grant.AdmittedAt, grant.Preflight.ObservedAt, attempt.Deadline) &&
		grant.ExpiresAt.After(grant.AdmittedAt) && !grant.ExpiresAt.After(attempt.Deadline) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationWriterFenceWindow &&
		(request.Preflight == nil && grant.Replay || request.Preflight != nil && *request.Preflight == grant.Preflight)
}

func validPostgresCutoverDrainGrant(
	grant backingchange.PostgresReplicationWriterDrainGrant,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	p := grant.Preflight
	return p.Validate() == nil && len(p.Backends) > 0 && grant.Revision > p.Intent.IsolationRevision &&
		validPostgresCutoverIntent(p.Intent.Fence, attempt, request.FenceRevision) &&
		validPostgresBridgeWireInstant(p.ObservedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(grant.AdmittedAt, p.ObservedAt, attempt.Deadline) &&
		grant.ExpiresAt.After(grant.AdmittedAt) && !grant.ExpiresAt.After(attempt.Deadline) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationWriterDrainWindow &&
		(request.DrainPreflight == nil && grant.Replay || request.DrainPreflight != nil && p.Equal(*request.DrainPreflight))
}

func samePostgresWALProof(left, right PostgresReplicationWALProof) bool {
	return left.PriorRevision == right.PriorRevision && left.PriorEvidence == right.PriorEvidence &&
		left.Reference == right.Reference && left.ObservedAt.Equal(right.ObservedAt) && bytes.Equal(left.Proof, right.Proof)
}
