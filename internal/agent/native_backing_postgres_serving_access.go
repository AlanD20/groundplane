package agent

import (
	"context"
	"encoding/hex"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/backingaccess"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	postgresServingReviewKind   = "postgres_serving_access_review"
	postgresServingPasswordKind = "postgres_serving_password"
	postgresServingProofKind    = "postgres_serving_access_proof"
)

func (exchange *nativeExchange) verifyPostgresServingAccess(
	ctx context.Context,
	scope *agentpb.BackingChangePostgresServingAccessScope,
	closure workexecution.Input,
	observe backingaccess.PostgresRestoreObserver,
	managedListener netip.Addr,
) (*backingaccess.PostgresRestoreAccessObservation, error) {
	request, _, err := postgrescandidateaccess.OpenAuthenticatedServingScope(scope, exchange.identity)
	if err != nil {
		return nil, err
	}
	if expiry := request.Replacement.ExpiresAt; !expiry.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, expiry)
		defer cancel()
	}
	route, err := postgrescandidateaccess.ServingRequestRoute(postgresServingReviewKind, scope)
	if err != nil {
		return nil, err
	}
	identity := scope.GetObserved().GetAttempt()
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresServingAccessRequest{
			BackingChangePostgresServingAccessRequest: scope,
		}},
		identity,
		postgresServingReviewKind,
		route,
	)
	if err != nil {
		return nil, err
	}
	review, reviewRef, err := postgrescandidateaccess.OpenServingReview(
		response.GetBackingChangePostgresServingAccessDelivery(),
		scope,
	)
	if err != nil || review.Closure != closure {
		return nil, invalidNativePostgresServing()
	}
	if len(review.Credentials) == 0 {
		return nil, nil
	}
	use := func(ctx context.Context, generation postgrescandidateaccess.Generation, consume func([]byte) error) error {
		return exchange.usePostgresServingPassword(ctx, scope, reviewRef, generation, consume)
	}
	var observation backingaccess.PostgresRestoreAccessObservation
	if managedListener.IsValid() {
		observation, err = backingaccess.ObserveManagedPostgresRestoreAccess(
			ctx,
			managedListener,
			request.Observation,
			reviewRef,
			review,
			observe,
			use,
		)
	} else {
		observation, err = backingaccess.ObservePostgresRestoreAccess(ctx, request.Observation, reviewRef, review, observe, use)
	}
	if err != nil {
		return nil, err
	}
	digest, err := hex.DecodeString(observation.ChecksSHA256)
	if err != nil {
		return nil, invalidNativePostgresServing()
	}
	proof := &agentpb.BackingChangePostgresServingAccessProof{
		Scope:                scope,
		Review:               postgrescandidateaccess.EncodeServingReference(reviewRef),
		ReobservedAtUnixNano: observation.Serving.ObservedAt.UnixNano(),
		ChecksSha256:         digest,
		CheckCount:           uint32(observation.CheckCount),
	}
	route, err = postgrescandidateaccess.ServingRequestRoute(postgresServingProofKind, proof)
	if err != nil {
		return nil, err
	}
	response, err = exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresServingAccessProof{
			BackingChangePostgresServingAccessProof: proof,
		}},
		identity,
		postgresServingProofKind,
		route,
	)
	if err != nil {
		return nil, err
	}
	ack := response.GetBackingChangePostgresServingAccessAck()
	if ack.GetProofRevision() <= request.GrantRevision || !proto.Equal(ack.GetAccepted(), proof) {
		return nil, invalidNativePostgresServing()
	}
	return &observation, nil
}

func (exchange *nativeExchange) usePostgresServingPassword(
	ctx context.Context,
	scope *agentpb.BackingChangePostgresServingAccessScope,
	review workexecution.Input,
	generation postgrescandidateaccess.Generation,
	consume func([]byte) error,
) error {
	ephemeral, err := ageinfra.GenerateKeypair()
	if err != nil {
		return err
	}
	facts, err := hex.DecodeString(generation.CiphertextSHA256)
	if err != nil {
		return invalidNativePostgresServing()
	}
	request := &agentpb.BackingChangePostgresServingPasswordRequest{
		Scope:                 scope,
		Review:                postgrescandidateaccess.EncodeServingReference(review),
		CredentialAttachId:    generation.AttachID,
		FactsRevision:         generation.Revision,
		FactsCiphertextSha256: facts,
		Recipient:             ephemeral.Recipient,
	}
	binding, err := postgrescandidateaccess.OpenServingPasswordBinding(request, exchange.identity)
	if err != nil {
		return err
	}
	digest, err := binding.Digest()
	if err != nil {
		return err
	}
	route, err := postgrescandidateaccess.ServingRequestRoute(postgresServingPasswordKind, request)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresServingPasswordRequest{
			BackingChangePostgresServingPasswordRequest: request,
		}},
		scope.GetObserved().GetAttempt(),
		postgresServingPasswordKind,
		route,
	)
	if err != nil {
		return err
	}
	wire := response.GetBackingChangePostgresServingPasswordDelivery()
	ciphertext := wire.GetCiphertext()
	defer clear(ciphertext)
	if len(ciphertext) == 0 || len(ciphertext) > postgrescandidateaccess.MaximumPasswordCiphertextBytes ||
		!proto.Equal(wire.GetRequest(), request) {
		return invalidNativePostgresServing()
	}
	return openPostgresPasswordEnvelope(ctx, ciphertext, ephemeral, digest, consume)
}

func validateNativeRequestAttempt(message *agentpb.AgentMessage, attempt *agentpb.WorkAttemptIdentity,
	authenticated workexecution.Identity,
) error {
	if handled, err := validateManagedPostgresAdoptionNativeRequest(message, attempt, authenticated); handled {
		return err
	}
	if request := message.GetBackingChangePostgresReplicationBridgeRetirementRequest(); request != nil {
		var err error
		switch request.GetAction().(type) {
		case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Created:
			_, _, err = executionplan.DecodePostgresReplicationBridgeRetirementCreatedRequest(request, authenticated)
		case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AttachObserved:
			_, _, err = executionplan.DecodePostgresReplicationBridgeAttachObservationRequest(request, authenticated)
		case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotObserved:
			_, _, err = executionplan.DecodePostgresReplicationSlotRecoveryObservationRequest(request, authenticated)
		case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachLookup,
			*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachPreflight,
			*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Detached:
			_, _, _, err = executionplan.DecodePostgresReplicationBridgeDetachRequest(request, authenticated)
		default:
			switch {
			case executionplan.IsPostgresReplicationInterruptedStartRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationInterruptedStartRequest(request, authenticated)
			case executionplan.IsPostgresReplicationInterruptedCreateRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationInterruptedCreateRequest(request, authenticated)
			case executionplan.IsPostgresReplicationInterruptedStorageRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationInterruptedStorageRequest(request, authenticated)
			case executionplan.IsPostgresReplicationInterruptedShutdownRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationInterruptedShutdownRequest(request, authenticated)
			case executionplan.IsPostgresReplicationInterruptedPromotionRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationInterruptedPromotionRequest(request, authenticated)
			case executionplan.IsPostgresReplicationBeforeEnableRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationBeforeEnableRequest(request, authenticated)
			case executionplan.IsPostgresReplicationVerifyFinalDataRecoveryRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationVerifyFinalDataRecoveryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationWriterRecoveryDrainRequest(request):
				_, _, _, err = executionplan.DecodePostgresReplicationWriterRecoveryDrainRequest(request, authenticated)
			case executionplan.IsPostgresReplicationWriterFenceCutoffRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationWriterFenceCutoffRequest(request, authenticated)
			case executionplan.IsPostgresReplicationWriterFenceRecoveryObservationRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationWriterFenceRecoveryObservationRequest(request, authenticated)
			case executionplan.IsPostgresReplicationWALUndoRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationWALUndoRequest(request, authenticated)
			case executionplan.IsPostgresReplicationStandbyAccessRetirementRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationStandbyAccessRetirementRequest(request, authenticated)
			case executionplan.IsPostgresReplicationStandbyAccessRetryRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationStandbyAccessRetryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationStandbyRemovalRetryRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationStandbyRemovalRetryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationStandbyRemovalRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationStandbyRemovalRequest(request, authenticated)
			case executionplan.IsPostgresReplicationStandbyStopRetryRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationStandbyStopRetryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationStandbyStopRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationStandbyStopRequest(request, authenticated)
			case executionplan.IsPostgresReplicationStandbyRecoveryRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationStandbyRecoveryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(request):
				_, _, _, err = executionplan.DecodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceTLSRetirementRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationProtectedSourceTLSRetirementRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(request):
				_, _, _, err = executionplan.DecodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceRoleRetirementRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationProtectedSourceRoleRetirementRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceReloadRecoveryRequest(request):
				_, _, _, err = executionplan.DecodePostgresReplicationProtectedSourceReloadRecoveryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceReloadRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationProtectedSourceReloadRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceSQLRecoveryRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationProtectedSourceSQLRecoveryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceUndoContinuationRequest(request):
				_, _, _, err = executionplan.DecodePostgresReplicationProtectedSourceUndoContinuationRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceFileUndoRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationProtectedSourceFileUndoRequest(request, authenticated)
			case executionplan.IsPostgresReplicationProtectedSourceRecoveryRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationProtectedSourceRecoveryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationWALRecoveryRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationWALRecoveryRequest(request, authenticated)
			case executionplan.IsPostgresReplicationAdmittedSeedStageRequest(request):
				_, _, _, err = executionplan.DecodePostgresReplicationAdmittedSeedStageRequest(request, authenticated)
			case executionplan.IsPostgresReplicationAdmittedSeedRemovalRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationAdmittedSeedRemovalRequest(request, authenticated)
			case executionplan.IsPostgresReplicationSeedStopRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationSeedStopRequest(request, authenticated)
			case executionplan.IsPostgresReplicationSeedObservationRequest(request):
				_, _, err = executionplan.DecodePostgresReplicationSeedObservationRequest(request, authenticated)
			case executionplan.IsPostgresReplicationSeedHelperRetirementRequest(request):
				_, _, _, err = executionplan.DecodePostgresReplicationSeedHelperRetirementRequest(request, authenticated)
			case executionplan.IsPostgresReplicationSeedStageRetirementRequest(request):
				_, _, _, err = executionplan.DecodePostgresReplicationSeedStageRetirementRequest(request, authenticated)
			case executionplan.IsPostgresReplicationSlotRetirementRequest(request):
				_, _, _, err = executionplan.DecodePostgresReplicationSlotRetirementRequest(request, authenticated)
			default:
				_, _, _, err = executionplan.DecodePostgresReplicationBridgeRetirementRequest(request, authenticated)
			}
		}
		if err != nil || !proto.Equal(request.GetScope().GetForward(), attempt) {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	if request := message.GetBackingChangeManagedPostgresStorageRetirementRequest(); request != nil {
		_, _, _, err := executionplan.OpenInterruptedManagedPostgresStorageRetirementRequest(request, authenticated)
		if err != nil || !proto.Equal(request.GetScope().GetForward(), attempt) {
			return invalidInterruptedPostgresCleanup()
		}
		return nil
	}
	if request := message.GetBackingChangeManagedPostgresFenceShutdownRequest(); request != nil {
		_, _, err := executionplan.OpenInterruptedManagedPostgresFenceShutdownRequest(request, authenticated)
		if err != nil || !proto.Equal(request.GetScope().GetForward(), attempt) {
			return invalidManagedPostgresOriginalRecovery()
		}
		return nil
	}
	if takeover := message.GetBackingChangeManagedPostgresRollbackShutdownTakeoverRequest(); takeover != nil {
		_, _, err := executionplan.OpenManagedPostgresRollbackShutdownTakeoverRequest(takeover, authenticated)
		if err != nil || !proto.Equal(takeover.GetScope().GetOriginal().GetAttempt(), attempt) {
			return invalidManagedPostgresRollbackServingRecovery()
		}
		return nil
	}
	if report := message.GetBackingChangeManagedPostgresRollbackFencedRecoveryReport(); report != nil {
		_, _, err := executionplan.OpenManagedPostgresRollbackFencedRecoveryReport(report, authenticated)
		if err != nil || !proto.Equal(report.GetScope().GetOriginal().GetAttempt(), attempt) {
			return invalidManagedPostgresRollbackServingRecovery()
		}
		return nil
	}
	if report := message.GetBackingChangeManagedPostgresRollbackOriginalRecoveryReport(); report != nil {
		_, _, err := executionplan.OpenManagedPostgresRollbackOriginalRecoveryReport(report, authenticated)
		if err != nil || !proto.Equal(report.GetScope().GetOriginal().GetAttempt(), attempt) {
			return invalidManagedPostgresRollbackServingRecovery()
		}
		return nil
	}
	if takeover := message.GetBackingChangeManagedPostgresRollbackStartTakeoverRequest(); takeover != nil {
		_, _, err := executionplan.OpenManagedPostgresRollbackStartTakeoverRequest(takeover, authenticated)
		if err != nil || !proto.Equal(takeover.GetScope().GetOriginal().GetAttempt(), attempt) {
			return invalidManagedPostgresRollbackServingRecovery()
		}
		return nil
	}
	if report := message.GetBackingChangeManagedPostgresRollbackStartedRecoveryReport(); report != nil {
		_, _, err := executionplan.OpenManagedPostgresRollbackStartedRecoveryReport(report, authenticated)
		if err != nil || !proto.Equal(report.GetScope().GetOriginal().GetAttempt(), attempt) {
			return invalidManagedPostgresRollbackServingRecovery()
		}
		return nil
	}
	if takeover := message.GetBackingChangeManagedPostgresRollbackSwitchTakeoverRequest(); takeover != nil {
		_, _, err := executionplan.OpenManagedPostgresRollbackSwitchTakeoverRequest(takeover, authenticated)
		if err != nil || !proto.Equal(takeover.GetScope().GetOriginal().GetAttempt(), attempt) {
			return invalidManagedPostgresRollbackServingRecovery()
		}
		return nil
	}
	if report := message.GetBackingChangeManagedPostgresRollbackSwitchRecoveryReport(); report != nil {
		_, _, err := executionplan.OpenManagedPostgresRollbackSwitchRecoveryReport(report, authenticated)
		if err != nil || !proto.Equal(report.GetScope().GetOriginal().GetAttempt(), attempt) {
			return invalidManagedPostgresRollbackServingRecovery()
		}
		return nil
	}
	if takeover := message.GetBackingChangeManagedPostgresRollbackPolicyTakeoverRequest(); takeover != nil {
		_, _, _, err := executionplan.OpenManagedPostgresRollbackPolicyTakeoverRequest(takeover, authenticated)
		if err != nil || !proto.Equal(takeover.GetScope().GetOriginal().GetAttempt(), attempt) {
			return invalidManagedPostgresRollbackServingRecovery()
		}
		return nil
	}
	if handled, err := authorizeManagedPostgresRestartNativeRequest(message, attempt, authenticated); handled {
		return err
	}
	if request := message.GetBackingChangeMysqlServingAccessRequest(); request.GetScope().GetRecovered() != nil {
		return authorizeInterruptedMySQLServingAccess(request, attempt, authenticated, time.Now())
	}
	var scope *agentpb.BackingChangePostgresServingAccessScope
	switch payload := message.GetPayload().(type) {
	case *agentpb.AgentMessage_BackingChangePostgresServingAccessRequest:
		scope = payload.BackingChangePostgresServingAccessRequest
	case *agentpb.AgentMessage_BackingChangePostgresServingPasswordRequest:
		scope = payload.BackingChangePostgresServingPasswordRequest.GetScope()
	case *agentpb.AgentMessage_BackingChangePostgresServingAccessProof:
		scope = payload.BackingChangePostgresServingAccessProof.GetScope()
	}
	if scope.GetReplacement() == nil {
		_, err := workexecution.DecodeAgentAttempt(attempt, authenticated)
		return err
	}
	return authorizeReplacementServingScope(scope, attempt, authenticated)
}

func authorizeReplacementServingScope(scope *agentpb.BackingChangePostgresServingAccessScope,
	attempt *agentpb.WorkAttemptIdentity, authenticated workexecution.Identity,
) error {
	request, _, err := postgrescandidateaccess.OpenAuthenticatedServingScope(scope, authenticated)
	if err != nil || !proto.Equal(scope.GetObserved().GetAttempt(), attempt) ||
		!time.Now().Before(request.Replacement.ExpiresAt) {
		return invalidNativePostgresServing()
	}
	return nil
}

func postgresServingAccessResponseRoute(message *agentpb.ControllerMessage, authenticated workexecution.Identity,
) (identity *agentpb.WorkAttemptIdentity, kind, route string, err error) {
	var request proto.Message
	var scope *agentpb.BackingChangePostgresServingAccessScope
	switch {
	case message.GetBackingChangePostgresServingAccessDelivery() != nil:
		delivery := message.GetBackingChangePostgresServingAccessDelivery()
		if len(delivery.GetReviewedAccess()) == 0 ||
			len(delivery.GetReviewedAccess()) > postgrescandidateaccess.MaximumReviewBytes {
			return nil, "", "", invalidNativePostgresServing()
		}
		scope = delivery.GetRequest()
		request, kind = scope, postgresServingReviewKind
	case message.GetBackingChangePostgresServingPasswordDelivery() != nil:
		delivery := message.GetBackingChangePostgresServingPasswordDelivery()
		if len(delivery.GetCiphertext()) == 0 ||
			len(delivery.GetCiphertext()) > postgrescandidateaccess.MaximumPasswordCiphertextBytes {
			return nil, "", "", invalidNativePostgresServing()
		}
		scope = delivery.GetRequest().GetScope()
		request, kind = delivery.GetRequest(), postgresServingPasswordKind
	default:
		ack := message.GetBackingChangePostgresServingAccessAck()
		proof := ack.GetAccepted()
		if ack.GetProofRevision() <= proof.GetScope().GetObserved().GetGrantRevision() {
			return nil, "", "", invalidNativePostgresServing()
		}
		scope = proof.GetScope()
		request, kind = proof, postgresServingProofKind
	}
	identity = scope.GetObserved().GetAttempt()
	if err := executionplan.RejectUnknown(message); err != nil {
		return nil, "", "", err
	}
	if scope.GetReplacement() != nil {
		if err := authorizeReplacementServingScope(scope, identity, authenticated); err != nil {
			return nil, "", "", err
		}
	}
	route, err = postgrescandidateaccess.ServingRequestRoute(kind, request)
	return
}
