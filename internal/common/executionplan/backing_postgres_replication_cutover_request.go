package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const PostgresReplicationCutoverExchangeKind = "backing_change_postgres_replication_cutover"
const maxPostgresDrainWireBytes = 16 * 1024

type PostgresReplicationCutoverAction string

const (
	PreparePostgresDisconnect             PostgresReplicationCutoverAction = "prepare_disconnect"
	AdmitPostgresDisconnect               PostgresReplicationCutoverAction = "admit_disconnect"
	LookupPostgresDisconnect              PostgresReplicationCutoverAction = "lookup_disconnect"
	RecordPostgresRestartExclusion        PostgresReplicationCutoverAction = "record_restart_exclusion"
	LookupPostgresRestartExclusion        PostgresReplicationCutoverAction = "lookup_restart_exclusion"
	RecordPostgresIsolation               PostgresReplicationCutoverAction = "record_isolation"
	LookupPostgresIsolation               PostgresReplicationCutoverAction = "lookup_isolation"
	AdmitPostgresDrain                    PostgresReplicationCutoverAction = "admit_drain"
	LookupPostgresDrainGrant              PostgresReplicationCutoverAction = "lookup_drain_grant"
	RecordPostgresDrain                   PostgresReplicationCutoverAction = "record_drain"
	LookupPostgresDrain                   PostgresReplicationCutoverAction = "lookup_drain"
	RecordPostgresWALCutoff               PostgresReplicationCutoverAction = "record_wal_cutoff"
	LookupPostgresWALCutoff               PostgresReplicationCutoverAction = "lookup_wal_cutoff"
	RecordPostgresStandbyReplay           PostgresReplicationCutoverAction = "record_standby_replay"
	LookupPostgresStandbyReplay           PostgresReplicationCutoverAction = "lookup_standby_replay"
	PreparePostgresPrivatePromotion       PostgresReplicationCutoverAction = "prepare_private_promotion"
	AdmitPostgresPrivatePromotion         PostgresReplicationCutoverAction = "admit_private_promotion"
	LookupPostgresPrivatePromotionGrant   PostgresReplicationCutoverAction = "lookup_private_promotion_grant"
	RecordPostgresPrivatePromotion        PostgresReplicationCutoverAction = "record_private_promotion"
	LookupPostgresPrivatePromotion        PostgresReplicationCutoverAction = "lookup_private_promotion"
	AdmitPostgresPrivateShutdown          PostgresReplicationCutoverAction = "admit_private_shutdown"
	LookupPostgresPrivateShutdownGrant    PostgresReplicationCutoverAction = "lookup_private_shutdown_grant"
	RecordPostgresPrivateShutdown         PostgresReplicationCutoverAction = "record_private_shutdown"
	LookupPostgresPrivateShutdown         PostgresReplicationCutoverAction = "lookup_private_shutdown"
	AdmitPostgresStorageTransfer          PostgresReplicationCutoverAction = "admit_storage_transfer"
	LookupPostgresStorageTransferGrant    PostgresReplicationCutoverAction = "lookup_storage_transfer_grant"
	RecordPostgresStorageTransfer         PostgresReplicationCutoverAction = "record_storage_transfer"
	LookupPostgresStorageTransfer         PostgresReplicationCutoverAction = "lookup_storage_transfer"
	AdmitPostgresServingCreate            PostgresReplicationCutoverAction = "admit_serving_create"
	LookupPostgresServingCreateGrant      PostgresReplicationCutoverAction = "lookup_serving_create_grant"
	RecordPostgresServingCreated          PostgresReplicationCutoverAction = "record_serving_created"
	LookupPostgresServingCreated          PostgresReplicationCutoverAction = "lookup_serving_created"
	AdmitPostgresServingStart             PostgresReplicationCutoverAction = "admit_serving_start"
	LookupPostgresServingStartGrant       PostgresReplicationCutoverAction = "lookup_serving_start_grant"
	RecordPostgresServingStarted          PostgresReplicationCutoverAction = "record_serving_started"
	LookupPostgresServingStarted          PostgresReplicationCutoverAction = "lookup_serving_started"
	CommitPostgresServingEnable           PostgresReplicationCutoverAction = "commit_serving_enable"
	RecordPostgresDirectEndpoint          PostgresReplicationCutoverAction = "record_direct_endpoint"
	LookupPostgresDirectEndpoint          PostgresReplicationCutoverAction = "lookup_direct_endpoint"
	AdmitPostgresOriginalRetirement       PostgresReplicationCutoverAction = "admit_original_retirement"
	LookupPostgresOriginalRetirementGrant PostgresReplicationCutoverAction = "lookup_original_retirement_grant"
	RecordPostgresOriginalRetired         PostgresReplicationCutoverAction = "record_original_retired"
	LookupPostgresOriginalRetired         PostgresReplicationCutoverAction = "lookup_original_retired"
	AdmitPostgresReplacementRestart       PostgresReplicationCutoverAction = "admit_replacement_restart"
	LookupPostgresReplacementRestartGrant PostgresReplicationCutoverAction = "lookup_replacement_restart_grant"
	RecordPostgresReplacementRestarted    PostgresReplicationCutoverAction = "record_replacement_restarted"
	LookupPostgresReplacementRestarted    PostgresReplicationCutoverAction = "lookup_replacement_restarted"
)

type PostgresReplicationCutoverRequest struct {
	Action                     PostgresReplicationCutoverAction
	FenceRevision              int64
	ReplayGrantRevision        int64
	EnableRevision             int64
	PromotionRevision          int64
	ShutdownRevision           int64
	StorageRevision            int64
	CreatedRevision            int64
	StartedRevision            int64
	SwitchRevision             int64
	ServingRevision            int64
	RetirementRevision         int64
	OriginalRetiredRevision    int64
	ReplacementRestartRevision int64
	Preflight                  *backingchange.PostgresReplicationWriterFencePreflight
	Observation                *backingchange.PostgresReplicationWriterFenceObservation
	RestartExclusion           *backingchange.PostgresReplicationWriterRestartExclusion
	DrainPreflight             *backingchange.PostgresReplicationWriterDrainPreflight
	DrainObservation           *backingchange.PostgresReplicationWriterDrainObservation
	PromotionPreflight         *backingchange.PostgresReplicationPrivatePromotionPreflight
	PromotionObservation       *backingchange.PostgresReplicationPrivatePromotionObservation
	ShutdownObservation        *backingchange.PostgresReplicationPrivateShutdownObservation
	StorageTransferObservation *backingchange.PostgresReplicationStorageTransferObservation
	ServingCreated             *PostgresReplicationServingCreated
	ServingStarted             *PostgresReplicationServingStarted
	DirectEndpoint             *PostgresReplicationDirectEndpointObservation
	OriginalRetired            *PostgresReplicationOriginalRetired
	ReplacementRestarted       *PostgresReplicationReplacementRestarted
	WAL                        *PostgresReplicationWALProof
}

type PostgresReplicationWALProof struct {
	PriorRevision int64
	PriorEvidence workexecution.Input
	Reference     workexecution.Input
	Proof         []byte
	ObservedAt    time.Time
}

func EncodePostgresReplicationCutoverRequest(attempt workexecution.Attempt, request PostgresReplicationCutoverRequest,
) (*agentpb.BackingChangePostgresReplicationCutoverRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || !validPostgresReplicationCutoverRequest(attempt, request) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationCutoverRequest{Attempt: identity,
		FenceRevision: request.FenceRevision, StartedAtUnixNano: attempt.StartedAt.UnixNano(), ReplayGrantRevision: request.ReplayGrantRevision,
		EnableRevision: request.EnableRevision, PromotionRevision: request.PromotionRevision,
		ShutdownRevision: request.ShutdownRevision, StorageRevision: request.StorageRevision,
		CreatedRevision: request.CreatedRevision, StartedRevision: request.StartedRevision, SwitchRevision: request.SwitchRevision,
		ServingRevision: request.ServingRevision, RetirementRevision: request.RetirementRevision,
		OriginalRetiredRevision: request.OriginalRetiredRevision, ReplacementRestartRevision: request.ReplacementRestartRevision}
	switch request.Action {
	case PreparePostgresDisconnect:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_PrepareDisconnect{PrepareDisconnect: true}
	case AdmitPostgresDisconnect:
		raw, err := json.Marshal(request.Preflight)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_DisconnectPreflight{
			DisconnectPreflight: raw,
		}
	case LookupPostgresDisconnect:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupDisconnectGrant{
			LookupDisconnectGrant: true,
		}
	case RecordPostgresRestartExclusion, LookupPostgresRestartExclusion:
		raw, err := json.Marshal(
			postgresRestartExclusionRequest{Action: request.Action, Observation: request.RestartExclusion},
		)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_DisconnectObservation{
			DisconnectObservation: raw,
		}
	case RecordPostgresIsolation:
		raw, err := json.Marshal(request.Observation)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_DisconnectObservation{
			DisconnectObservation: raw,
		}
	case LookupPostgresIsolation:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupDisconnectObservation{
			LookupDisconnectObservation: true,
		}
	case AdmitPostgresDrain:
		raw, err := json.Marshal(request.DrainPreflight)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_DrainPreflight{DrainPreflight: raw}
	case LookupPostgresDrainGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupDrainGrant{LookupDrainGrant: true}
	case RecordPostgresDrain:
		raw, err := json.Marshal(request.DrainObservation)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_DrainObservation{DrainObservation: raw}
	case LookupPostgresDrain:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupDrainObservation{
			LookupDrainObservation: true,
		}
	case RecordPostgresWALCutoff:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_Cutoff{
			Cutoff: encodePostgresWALProof(*request.WAL),
		}
	case LookupPostgresWALCutoff:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupCutoff{LookupCutoff: true}
	case RecordPostgresStandbyReplay:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_Replay{
			Replay: encodePostgresWALProof(*request.WAL),
		}
	case LookupPostgresStandbyReplay:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupReplay{LookupReplay: true}
	case PreparePostgresPrivatePromotion:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_PreparePrivatePromotion{
			PreparePrivatePromotion: true,
		}
	case AdmitPostgresPrivatePromotion:
		raw, err := json.Marshal(request.PromotionPreflight)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_PrivatePromotionPreflight{
			PrivatePromotionPreflight: raw,
		}
	case LookupPostgresPrivatePromotionGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupPrivatePromotionGrant{
			LookupPrivatePromotionGrant: true,
		}
	case RecordPostgresPrivatePromotion:
		raw, err := json.Marshal(request.PromotionObservation)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_PrivatePromotionObservation{
			PrivatePromotionObservation: raw,
		}
	case LookupPostgresPrivatePromotion:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupPrivatePromotionObservation{
			LookupPrivatePromotionObservation: true,
		}
	case AdmitPostgresPrivateShutdown:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_AdmitPrivateShutdown{
			AdmitPrivateShutdown: true,
		}
	case LookupPostgresPrivateShutdownGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupPrivateShutdownGrant{
			LookupPrivateShutdownGrant: true,
		}
	case RecordPostgresPrivateShutdown:
		raw, err := json.Marshal(request.ShutdownObservation)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_PrivateShutdownObservation{
			PrivateShutdownObservation: raw,
		}
	case LookupPostgresPrivateShutdown:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupPrivateShutdownObservation{
			LookupPrivateShutdownObservation: true,
		}
	case AdmitPostgresStorageTransfer:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_AdmitStorageTransfer{
			AdmitStorageTransfer: true,
		}
	case LookupPostgresStorageTransferGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupStorageTransferGrant{
			LookupStorageTransferGrant: true,
		}
	case RecordPostgresStorageTransfer:
		raw, err := json.Marshal(request.StorageTransferObservation)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_StorageTransferObservation{
			StorageTransferObservation: raw,
		}
	case LookupPostgresStorageTransfer:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupStorageTransferObservation{
			LookupStorageTransferObservation: true,
		}
	case AdmitPostgresServingCreate:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_AdmitServingCreate{
			AdmitServingCreate: true,
		}
	case LookupPostgresServingCreateGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupServingCreateGrant{
			LookupServingCreateGrant: true,
		}
	case RecordPostgresServingCreated:
		raw, err := json.Marshal(request.ServingCreated)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_ServingCreated{ServingCreated: raw}
	case LookupPostgresServingCreated:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupServingCreated{
			LookupServingCreated: true,
		}
	case AdmitPostgresServingStart:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_AdmitServingStart{AdmitServingStart: true}
	case LookupPostgresServingStartGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupServingStartGrant{
			LookupServingStartGrant: true,
		}
	case RecordPostgresServingStarted:
		raw, err := json.Marshal(request.ServingStarted)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_ServingStarted{ServingStarted: raw}
	case LookupPostgresServingStarted:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupServingStarted{
			LookupServingStarted: true,
		}
	case CommitPostgresServingEnable:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_CommitServingEnable{
			CommitServingEnable: true,
		}
	case RecordPostgresDirectEndpoint:
		raw, err := json.Marshal(request.DirectEndpoint)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_DirectEndpointObservation{
			DirectEndpointObservation: raw,
		}
	case LookupPostgresDirectEndpoint:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupDirectEndpoint{
			LookupDirectEndpoint: true,
		}
	case AdmitPostgresOriginalRetirement:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_AdmitOriginalRetirement{
			AdmitOriginalRetirement: true,
		}
	case LookupPostgresOriginalRetirementGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupOriginalRetirementGrant{
			LookupOriginalRetirementGrant: true,
		}
	case RecordPostgresOriginalRetired:
		raw, err := json.Marshal(request.OriginalRetired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_OriginalRetired{OriginalRetired: raw}
	case LookupPostgresOriginalRetired:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupOriginalRetired{
			LookupOriginalRetired: true,
		}
	case AdmitPostgresReplacementRestart:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_AdmitReplacementRestart{
			AdmitReplacementRestart: true,
		}
	case LookupPostgresReplacementRestartGrant:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupReplacementRestartGrant{
			LookupReplacementRestartGrant: true,
		}
	case RecordPostgresReplacementRestarted:
		raw, err := json.Marshal(request.ReplacementRestarted)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_ReplacementRestarted{
			ReplacementRestarted: raw,
		}
	case LookupPostgresReplacementRestarted:
		wire.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_LookupReplacementRestarted{
			LookupReplacementRestarted: true,
		}
	}
	return wire, nil
}

func OpenPostgresReplicationCutoverRequest(wire *agentpb.BackingChangePostgresReplicationCutoverRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, PostgresReplicationCutoverRequest, error) {
	var zero PostgresReplicationCutoverRequest
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), authenticated)
	if err != nil || RejectUnknown(wire) != nil ||
		!openPostgresReplicationStandbyStartedAt(&attempt, wire.GetStartedAtUnixNano()) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	request := PostgresReplicationCutoverRequest{
		FenceRevision:              wire.GetFenceRevision(),
		ReplayGrantRevision:        wire.GetReplayGrantRevision(),
		EnableRevision:             wire.GetEnableRevision(),
		PromotionRevision:          wire.GetPromotionRevision(),
		ShutdownRevision:           wire.GetShutdownRevision(),
		StorageRevision:            wire.GetStorageRevision(),
		CreatedRevision:            wire.GetCreatedRevision(),
		StartedRevision:            wire.GetStartedRevision(),
		SwitchRevision:             wire.GetSwitchRevision(),
		ServingRevision:            wire.GetServingRevision(),
		RetirementRevision:         wire.GetRetirementRevision(),
		OriginalRetiredRevision:    wire.GetOriginalRetiredRevision(),
		ReplacementRestartRevision: wire.GetReplacementRestartRevision(),
	}
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_DisconnectPreflight:
		request.Action, request.Preflight = AdmitPostgresDisconnect, new(backingchange.PostgresReplicationWriterFencePreflight)
		err = decodePostgresBridgeCanonical(action.DisconnectPreflight, request.Preflight)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_DisconnectObservation:
		if action == nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		err = decodePostgresCutoverDisconnectObservation(action.DisconnectObservation, &request)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_DrainPreflight:
		request.Action, request.DrainPreflight = AdmitPostgresDrain, new(backingchange.PostgresReplicationWriterDrainPreflight)
		err = decodeBoundedPostgresCanonical(action.DrainPreflight, request.DrainPreflight, maxPostgresDrainWireBytes)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_DrainObservation:
		request.Action, request.DrainObservation = RecordPostgresDrain, new(backingchange.PostgresReplicationWriterDrainObservation)
		err = decodePostgresBridgeCanonical(action.DrainObservation, request.DrainObservation)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_Cutoff:
		request.Action, request.WAL = RecordPostgresWALCutoff, decodePostgresWALProof(action.Cutoff)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_Replay:
		request.Action, request.WAL = RecordPostgresStandbyReplay, decodePostgresWALProof(action.Replay)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_PrivatePromotionPreflight:
		request.Action, request.PromotionPreflight = AdmitPostgresPrivatePromotion, new(backingchange.PostgresReplicationPrivatePromotionPreflight)
		err = decodePostgresBridgeCanonical(action.PrivatePromotionPreflight, request.PromotionPreflight)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_PrivatePromotionObservation:
		request.Action, request.PromotionObservation = RecordPostgresPrivatePromotion, new(backingchange.PostgresReplicationPrivatePromotionObservation)
		err = decodePostgresBridgeCanonical(action.PrivatePromotionObservation, request.PromotionObservation)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_PrivateShutdownObservation:
		request.Action, request.ShutdownObservation = RecordPostgresPrivateShutdown, new(backingchange.PostgresReplicationPrivateShutdownObservation)
		err = decodePostgresBridgeCanonical(action.PrivateShutdownObservation, request.ShutdownObservation)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_StorageTransferObservation:
		request.Action, request.StorageTransferObservation = RecordPostgresStorageTransfer, new(backingchange.PostgresReplicationStorageTransferObservation)
		err = decodePostgresBridgeCanonical(action.StorageTransferObservation, request.StorageTransferObservation)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_ServingCreated:
		request.Action, request.ServingCreated = RecordPostgresServingCreated, new(PostgresReplicationServingCreated)
		err = decodePostgresBridgeCanonical(action.ServingCreated, request.ServingCreated)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_ServingStarted:
		request.Action, request.ServingStarted = RecordPostgresServingStarted, new(PostgresReplicationServingStarted)
		err = decodePostgresBridgeCanonical(action.ServingStarted, request.ServingStarted)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_DirectEndpointObservation:
		request.Action, request.DirectEndpoint = RecordPostgresDirectEndpoint, new(PostgresReplicationDirectEndpointObservation)
		err = decodePostgresBridgeCanonical(action.DirectEndpointObservation, request.DirectEndpoint)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_OriginalRetired:
		request.Action, request.OriginalRetired = RecordPostgresOriginalRetired, new(PostgresReplicationOriginalRetired)
		err = decodePostgresBridgeCanonical(action.OriginalRetired, request.OriginalRetired)
	case *agentpb.BackingChangePostgresReplicationCutoverRequest_ReplacementRestarted:
		request.Action, request.ReplacementRestarted = RecordPostgresReplacementRestarted, new(PostgresReplicationReplacementRestarted)
		err = decodePostgresBridgeCanonical(action.ReplacementRestarted, request.ReplacementRestarted)
	default:
		request.Action = openPostgresCutoverLookup(wire)
	}
	if err != nil || !validPostgresReplicationCutoverRequest(attempt, request) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, request, nil
}

func openPostgresCutoverLookup(
	wire *agentpb.BackingChangePostgresReplicationCutoverRequest,
) PostgresReplicationCutoverAction {
	switch {
	case wire.GetPrepareDisconnect():
		return PreparePostgresDisconnect
	case wire.GetLookupDisconnectGrant():
		return LookupPostgresDisconnect
	case wire.GetLookupDisconnectObservation():
		return LookupPostgresIsolation
	case wire.GetLookupDrainGrant():
		return LookupPostgresDrainGrant
	case wire.GetLookupDrainObservation():
		return LookupPostgresDrain
	case wire.GetLookupCutoff():
		return LookupPostgresWALCutoff
	case wire.GetLookupReplay():
		return LookupPostgresStandbyReplay
	case wire.GetPreparePrivatePromotion():
		return PreparePostgresPrivatePromotion
	case wire.GetLookupPrivatePromotionGrant():
		return LookupPostgresPrivatePromotionGrant
	case wire.GetLookupPrivatePromotionObservation():
		return LookupPostgresPrivatePromotion
	case wire.GetAdmitPrivateShutdown():
		return AdmitPostgresPrivateShutdown
	case wire.GetLookupPrivateShutdownGrant():
		return LookupPostgresPrivateShutdownGrant
	case wire.GetLookupPrivateShutdownObservation():
		return LookupPostgresPrivateShutdown
	case wire.GetAdmitStorageTransfer():
		return AdmitPostgresStorageTransfer
	case wire.GetLookupStorageTransferGrant():
		return LookupPostgresStorageTransferGrant
	case wire.GetLookupStorageTransferObservation():
		return LookupPostgresStorageTransfer
	case wire.GetAdmitServingCreate():
		return AdmitPostgresServingCreate
	case wire.GetLookupServingCreateGrant():
		return LookupPostgresServingCreateGrant
	case wire.GetLookupServingCreated():
		return LookupPostgresServingCreated
	case wire.GetAdmitServingStart():
		return AdmitPostgresServingStart
	case wire.GetLookupServingStartGrant():
		return LookupPostgresServingStartGrant
	case wire.GetLookupServingStarted():
		return LookupPostgresServingStarted
	case wire.GetCommitServingEnable():
		return CommitPostgresServingEnable
	case wire.GetLookupDirectEndpoint():
		return LookupPostgresDirectEndpoint
	case wire.GetAdmitOriginalRetirement():
		return AdmitPostgresOriginalRetirement
	case wire.GetLookupOriginalRetirementGrant():
		return LookupPostgresOriginalRetirementGrant
	case wire.GetLookupOriginalRetired():
		return LookupPostgresOriginalRetired
	case wire.GetAdmitReplacementRestart():
		return AdmitPostgresReplacementRestart
	case wire.GetLookupReplacementRestartGrant():
		return LookupPostgresReplacementRestartGrant
	case wire.GetLookupReplacementRestarted():
		return LookupPostgresReplacementRestarted
	default:
		return ""
	}
}
