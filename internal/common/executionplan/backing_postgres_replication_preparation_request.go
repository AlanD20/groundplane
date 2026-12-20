package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const PostgresReplicationPreparationExchangeKind = "backing_change_postgres_replication_preparation"

type PostgresReplicationPreparationAction string

const (
	AdmitPostgresReplicationSlot         PostgresReplicationPreparationAction = "admit_slot"
	LookupPostgresReplicationSlotGrant   PostgresReplicationPreparationAction = "lookup_slot_grant"
	RecordPostgresReplicationSlot        PostgresReplicationPreparationAction = "record_slot"
	LookupPostgresReplicationSlotReceipt PostgresReplicationPreparationAction = "lookup_slot_receipt"
	AdmitPostgresReplicationSeedLaunch   PostgresReplicationPreparationAction = "admit_seed_launch"
	LookupPostgresReplicationSeedLaunch  PostgresReplicationPreparationAction = "lookup_seed_launch"
	AdmitPostgresReplicationWALPolicy    PostgresReplicationPreparationAction = "admit_wal_policy"
	LookupPostgresReplicationWALGrant    PostgresReplicationPreparationAction = "lookup_wal_policy_grant"
	RecordPostgresReplicationWALPolicy   PostgresReplicationPreparationAction = "record_wal_policy"
)

type PostgresReplicationPreparationRequest struct {
	Action                  PostgresReplicationPreparationAction
	VerifyCandidateRevision int64
	Intent                  backingchange.PostgresReplicationSlotIntent
	SlotGrantRevision       int64
	SlotReceiptRevision     int64
	SlotReceiptEvidence     workexecution.Input
	SlotPreflight           *backingchange.PostgresReplicationSlotPreflight
	SlotReceipt             *backingchange.PostgresReplicationSlotReceipt
	SeedLaunch              *backingchange.PostgresReplicationSeedLaunch
	WALPolicy               *backingchange.PostgresReplicationWALPolicyPreflight
	WALInstalled            *backingchange.PostgresReplicationWALInstalled
}

func EncodePostgresReplicationPreparationRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationPreparationRequest,
) (
	*agentpb.BackingChangePostgresReplicationPreparationRequest, error,
) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || !request.valid(attempt) {
		return nil, invalidBackingChangeDelivery()
	}
	intent, err := json.Marshal(request.Intent)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationPreparationRequest{
		Attempt: identity, AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), VerifyCandidateRevision: request.VerifyCandidateRevision,
		SlotIntent: intent, SlotGrantRevision: request.SlotGrantRevision, SlotReceiptRevision: request.SlotReceiptRevision,
	}
	if request.SlotReceiptEvidence != (workexecution.Input{}) {
		wire.SlotReceiptEvidence = managedEndpointWireReference(request.SlotReceiptEvidence)
	}
	switch request.Action {
	case AdmitPostgresReplicationSlot:
		raw, err := json.Marshal(request.SlotPreflight)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationPreparationRequest_AdmitSlot{AdmitSlot: raw}
	case LookupPostgresReplicationSlotGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationPreparationRequest_LookupSlotGrant{LookupSlotGrant: true}
	case RecordPostgresReplicationSlot:
		raw, err := json.Marshal(request.SlotReceipt)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationPreparationRequest_RecordSlot{RecordSlot: raw}
	case LookupPostgresReplicationSlotReceipt:
		wire.Action = &agentpb.BackingChangePostgresReplicationPreparationRequest_LookupSlotReceipt{
			LookupSlotReceipt: true,
		}
	case AdmitPostgresReplicationSeedLaunch:
		raw, err := json.Marshal(request.SeedLaunch)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationPreparationRequest_AdmitSeedLaunch{AdmitSeedLaunch: raw}
	case LookupPostgresReplicationSeedLaunch:
		wire.Action = &agentpb.BackingChangePostgresReplicationPreparationRequest_LookupSeedLaunch{
			LookupSeedLaunch: true,
		}
	case AdmitPostgresReplicationWALPolicy:
		raw, err := json.Marshal(request.WALPolicy)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationPreparationRequest_AdmitWalPolicy{AdmitWalPolicy: raw}
	case LookupPostgresReplicationWALGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationPreparationRequest_LookupWalPolicyGrant{
			LookupWalPolicyGrant: true,
		}
	case RecordPostgresReplicationWALPolicy:
		raw, err := json.Marshal(request.WALInstalled)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationPreparationRequest_RecordWalPolicy{RecordWalPolicy: raw}
	}
	return wire, nil
}

func DecodePostgresReplicationPreparationRequest(
	wire *agentpb.BackingChangePostgresReplicationPreparationRequest,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresReplicationPreparationRequest, error,
) {
	var zero PostgresReplicationPreparationRequest
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), identity)
	if err != nil || RejectUnknown(wire) != nil || wire.GetAttemptStartedAtUnixNano() <= 0 {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	started := time.Unix(0, wire.GetAttemptStartedAtUnixNano()).UTC()
	attempt.StartedAt = &started
	request := PostgresReplicationPreparationRequest{VerifyCandidateRevision: wire.GetVerifyCandidateRevision(),
		SlotGrantRevision: wire.GetSlotGrantRevision(), SlotReceiptRevision: wire.GetSlotReceiptRevision(),
		SlotReceiptEvidence: managedEndpointInput(wire.GetSlotReceiptEvidence())}
	if wire.GetSlotReceiptEvidence() != nil && request.SlotReceiptEvidence.Validate() != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	if err := decodePostgresBridgeCanonical(wire.GetSlotIntent(), &request.Intent); err != nil {
		return workexecution.Attempt{}, zero, err
	}
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationPreparationRequest_AdmitSlot:
		if action == nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		request.Action, request.SlotPreflight = AdmitPostgresReplicationSlot, new(backingchange.PostgresReplicationSlotPreflight)
		err = decodePostgresBridgeCanonical(action.AdmitSlot, request.SlotPreflight)
	case *agentpb.BackingChangePostgresReplicationPreparationRequest_LookupSlotGrant:
		if action != nil && action.LookupSlotGrant {
			request.Action = LookupPostgresReplicationSlotGrant
		}
	case *agentpb.BackingChangePostgresReplicationPreparationRequest_RecordSlot:
		if action == nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		request.Action, request.SlotReceipt = RecordPostgresReplicationSlot, new(backingchange.PostgresReplicationSlotReceipt)
		err = decodePostgresBridgeCanonical(action.RecordSlot, request.SlotReceipt)
	case *agentpb.BackingChangePostgresReplicationPreparationRequest_LookupSlotReceipt:
		if action != nil && action.LookupSlotReceipt {
			request.Action = LookupPostgresReplicationSlotReceipt
		}
	case *agentpb.BackingChangePostgresReplicationPreparationRequest_AdmitSeedLaunch:
		if action == nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		request.Action, request.SeedLaunch = AdmitPostgresReplicationSeedLaunch, new(backingchange.PostgresReplicationSeedLaunch)
		err = decodePostgresBridgeCanonical(action.AdmitSeedLaunch, request.SeedLaunch)
	case *agentpb.BackingChangePostgresReplicationPreparationRequest_LookupSeedLaunch:
		if action != nil && action.LookupSeedLaunch {
			request.Action = LookupPostgresReplicationSeedLaunch
		}
	case *agentpb.BackingChangePostgresReplicationPreparationRequest_AdmitWalPolicy:
		if action == nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		request.Action, request.WALPolicy = AdmitPostgresReplicationWALPolicy, new(backingchange.PostgresReplicationWALPolicyPreflight)
		err = decodePostgresBridgeCanonical(action.AdmitWalPolicy, request.WALPolicy)
	case *agentpb.BackingChangePostgresReplicationPreparationRequest_LookupWalPolicyGrant:
		if action != nil && action.LookupWalPolicyGrant {
			request.Action = LookupPostgresReplicationWALGrant
		}
	case *agentpb.BackingChangePostgresReplicationPreparationRequest_RecordWalPolicy:
		if action == nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		request.Action, request.WALInstalled = RecordPostgresReplicationWALPolicy, new(backingchange.PostgresReplicationWALInstalled)
		err = decodePostgresBridgeCanonical(action.RecordWalPolicy, request.WALInstalled)
	}
	if err != nil || !request.valid(attempt) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, request, nil
}

func PostgresReplicationPreparationRequestRoute(
	wire *agentpb.BackingChangePostgresReplicationPreparationRequest,
) (string, error) {
	if _, _, err := DecodePostgresReplicationPreparationRequest(wire, rollbackEchoIdentity(wire.GetAttempt())); err != nil {
		return "", err
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func (request PostgresReplicationPreparationRequest) valid(attempt workexecution.Attempt) bool {
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil ||
		!validPostgresPreparationTime(attempt, *attempt.StartedAt) ||
		request.VerifyCandidateRevision <= 0 ||
		!validPostgresPreparationSlotIntent(attempt, request.Intent) {
		return false
	}
	slotReceiptSet := request.SlotReceiptRevision != 0 || request.SlotReceiptEvidence != (workexecution.Input{})
	switch request.Action {
	case AdmitPostgresReplicationWALPolicy, LookupPostgresReplicationWALGrant, RecordPostgresReplicationWALPolicy:
		return request.SlotGrantRevision == 0 && !slotReceiptSet && request.SlotPreflight == nil &&
			request.SlotReceipt == nil &&
			request.SeedLaunch == nil &&
			request.validWALAction(attempt)
	}
	if request.WALInstalled != nil || request.WALPolicy != nil {
		return false
	}
	switch request.Action {
	case AdmitPostgresReplicationSlot, LookupPostgresReplicationSlotGrant:
		return request.SlotGrantRevision == 0 && !slotReceiptSet && request.SlotReceipt == nil &&
			request.SeedLaunch == nil &&
			(request.Action == AdmitPostgresReplicationSlot && request.SlotPreflight != nil &&
				request.validPreflight(attempt, *request.SlotPreflight) ||
				request.Action == LookupPostgresReplicationSlotGrant && request.SlotPreflight == nil)
	case RecordPostgresReplicationSlot, LookupPostgresReplicationSlotReceipt:
		return request.SlotGrantRevision > request.VerifyCandidateRevision && !slotReceiptSet &&
			request.SlotPreflight == nil && request.SeedLaunch == nil &&
			(request.Action == RecordPostgresReplicationSlot && request.SlotReceipt != nil && request.validSlotReceipt(attempt, *request.SlotReceipt) ||
				request.Action == LookupPostgresReplicationSlotReceipt && request.SlotReceipt == nil)
	case AdmitPostgresReplicationSeedLaunch, LookupPostgresReplicationSeedLaunch:
		return request.SlotGrantRevision == 0 && request.SlotReceiptRevision > request.VerifyCandidateRevision &&
			request.SlotReceiptEvidence.Validate() == nil && request.SlotReceiptEvidence.ID == attempt.Input.ID &&
			request.SlotPreflight == nil && request.SlotReceipt == nil &&
			(request.Action == AdmitPostgresReplicationSeedLaunch && request.SeedLaunch != nil && request.validSeedLaunch(attempt, *request.SeedLaunch) ||
				request.Action == LookupPostgresReplicationSeedLaunch && request.SeedLaunch == nil)
	default:
		return false
	}
}

func (request PostgresReplicationPreparationRequest) validWALAction(attempt workexecution.Attempt) bool {
	switch request.Action {
	case AdmitPostgresReplicationWALPolicy:
		return request.WALInstalled == nil && request.WALPolicy != nil &&
			request.WALPolicy.Validate(attempt, request.Intent) == nil
	case LookupPostgresReplicationWALGrant:
		return request.WALInstalled == nil && request.WALPolicy == nil
	case RecordPostgresReplicationWALPolicy:
		observed := request.WALInstalled
		return request.WALPolicy == nil && observed != nil &&
			observed.GrantRevision > request.VerifyCandidateRevision &&
			observed.PriorFile.Valid() &&
			observed.ActiveFile.Valid() &&
			observed.PriorFile != observed.ActiveFile &&
			observed.Source.Validate() == nil &&
			observed.WALKeepLimit > 0 &&
			observed.WALKeepLimit <= request.Intent.MaximumRetainedWALBytes &&
			validPostgresPreparationTime(attempt, observed.ObservedAt) &&
			validPostgresPreparationTime(attempt, observed.ConfigLoadedAt) &&
			!observed.ConfigLoadedAt.After(observed.ObservedAt)
	default:
		return false
	}
}

func validPostgresPreparationSlotIntent(
	attempt workexecution.Attempt,
	intent backingchange.PostgresReplicationSlotIntent,
) bool {
	effect := intent.Effect
	slot, prefix := strings.CutPrefix(intent.Slot, "gp_r_")
	decoded, err := hex.DecodeString(slot)
	return intent.AttemptID == attempt.ID && intent.TaskID == attempt.TaskID &&
		intent.WorkItemID == attempt.WorkItemID &&
		effect.Plan == attempt.Input &&
		effect.Step == backingchange.VerifyCandidate &&
		effect.Sequence == 1 &&
		effect.After == (workexecution.Input{}) &&
		effect.FinalCommit == (workexecution.Input{}) &&
		effect.EndpointEpoch == 0 &&
		effect.Target.Runtime == (workexecution.Input{}) &&
		ids.Validate(ids.KindVolume, effect.Target.VolumeID) == nil &&
		effect.CandidateInput.Validate() == nil &&
		intent.Source.Runtime.Validate() == nil &&
		ids.Validate(ids.KindVolume, intent.Source.VolumeID) == nil &&
		intent.Source.VolumeID != effect.Target.VolumeID &&
		prefix &&
		err == nil &&
		len(decoded) == 24 &&
		hex.EncodeToString(decoded) == slot &&
		intent.MaximumRetainedWALBytes > 0
}

func validPostgresPreparationTime(attempt workexecution.Attempt, at time.Time) bool {
	return at.Location() == time.UTC && postgresRollbackWireInstant(at) &&
		!at.Before(*attempt.StartedAt) && at.Before(attempt.Deadline)
}

func (request PostgresReplicationPreparationRequest) validPreflight(
	attempt workexecution.Attempt,
	proof backingchange.PostgresReplicationSlotPreflight,
) bool {
	return proof.Intent == request.Intent && proof.SlotAbsent && proof.Source.Validate() == nil &&
		proof.WALKeepLimit > 0 &&
		proof.WALKeepLimit <= request.Intent.MaximumRetainedWALBytes &&
		validPostgresPreparationTime(attempt, proof.ObservedAt)
}

func (request PostgresReplicationPreparationRequest) validSlotReceipt(
	attempt workexecution.Attempt,
	receipt backingchange.PostgresReplicationSlotReceipt,
) bool {
	restart, err := postgres16protocol.ParseWALLSN(receipt.RestartLSN)
	current, currentErr := postgres16protocol.ParseWALLSN(receipt.Source.FlushLSN)
	return receipt.Intent == request.Intent && receipt.GrantRevision == request.SlotGrantRevision &&
		err == nil && currentErr == nil && restart <= current && receipt.Source.Validate() == nil &&
		receipt.Inactive && receipt.SafeWALBytes > 0 && receipt.WALKeepLimit > 0 && receipt.WALKeepLimit <= request.Intent.MaximumRetainedWALBytes &&
		(receipt.WALStatus == "reserved" || receipt.WALStatus == "extended") && validPostgresPreparationTime(attempt, receipt.ObservedAt)
}

func (request PostgresReplicationPreparationRequest) validSeedLaunch(
	attempt workexecution.Attempt,
	launch backingchange.PostgresReplicationSeedLaunch,
) bool {
	return launch.Validate(attempt.ID) == nil && launch.SlotReceiptEvidence == request.SlotReceiptEvidence &&
		launch.SlotReceiptRevision == request.SlotReceiptRevision && launch.CandidateInput == request.Intent.Effect.CandidateInput &&
		launch.CandidateVolume == request.Intent.Effect.Target.VolumeID && imageref.IsDigestPinned(launch.ToolRepository) &&
		workloadimage.LocalIDValid(launch.ToolImageID) && validPostgresPreparationTime(attempt, launch.ObservedAt)
}
