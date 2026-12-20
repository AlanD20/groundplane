package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const postgresRollbackInspectionKind = "backing_change_postgres_rollback_inspection"

// PostgresRollbackInspectionMaterial owns the authenticated execution bytes.
// The rollback worker clears them as soon as its current inspection finishes.
type PostgresRollbackInspectionMaterial struct {
	CandidateRuntime []byte
	PriorRuntime     []byte
	OriginalArtifact []byte
}

func (material *PostgresRollbackInspectionMaterial) Clear() {
	if material == nil {
		return
	}
	clear(material.CandidateRuntime)
	clear(material.PriorRuntime)
	clear(material.OriginalArtifact)
	*material = PostgresRollbackInspectionMaterial{}
}

func (exchange *nativeExchange) RequestPostgresRollbackInspectionMaterial(
	ctx context.Context,
	attempt workexecution.Attempt,
	forward backingchange.Plan,
	prior backingchange.DirectPredecessor,
	fenceRevision int64,
	originalArtifact bool,
	replication ...*backingchange.PostgresReplicationRuntimePin,
) (PostgresRollbackInspectionMaterial, error) {
	var zero PostgresRollbackInspectionMaterial
	if !validNativeRollbackObservationTime(attempt, time.Now()) || attempt.Executor.HostID != prior.HostID ||
		forward.Mode != backingchange.Direct || !backingchange.IsPostgresRollbackSourceOperation(forward.Operation) || forward.PriorRuntime == nil ||
		forward.Validate() != nil || prior.Target.Engine != backingchange.Postgres ||
		prior.Target.ProjectID != forward.BackingProject || prior.Target.EnvironmentID != forward.Environment ||
		prior.Target.ServiceID != forward.Service || prior.Target.DataVolumeID != forward.PriorVolume {
		return zero, invalidNativePostgresRollback()
	}
	request, err := executionplan.EncodePostgresRollbackInspectionRequest(attempt, fenceRevision, originalArtifact)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackInspectionRequest{
			BackingChangePostgresRollbackInspectionRequest: request,
		}},
		request.GetAttempt(),
		postgresRollbackInspectionKind,
		fenceRevision,
		request,
	)
	if err != nil {
		return zero, err
	}
	delivery := response.GetBackingChangePostgresRollbackInspectionDelivery()
	defer executionplan.ClearPostgresRollbackInspectionDelivery(delivery)
	return openNativeRollbackInspectionDelivery(
		delivery,
		request,
		forward,
		prior,
		attempt.Executor.HostID,
		replication...)
}

func openNativeRollbackInspectionDelivery(
	delivery *agentpb.BackingChangePostgresRollbackInspectionDelivery,
	request *agentpb.BackingChangePostgresRollbackInspectionRequest,
	forward backingchange.Plan,
	prior backingchange.DirectPredecessor,
	hostID string,
	replication ...*backingchange.PostgresReplicationRuntimePin,
) (PostgresRollbackInspectionMaterial, error) {
	var zero PostgresRollbackInspectionMaterial
	if err := executionplan.ValidatePostgresRollbackInspectionDelivery(delivery, request); err != nil {
		return zero, err
	}
	if request.GetOriginalArtifact() {
		hash := sha256.Sum256(delivery.GetOriginalArtifact())
		if hex.EncodeToString(hash[:]) != prior.AppliedArtifactSHA256 {
			return zero, invalidNativePostgresRollback()
		}
		return PostgresRollbackInspectionMaterial{OriginalArtifact: slices.Clone(delivery.GetOriginalArtifact())}, nil
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(delivery.GetCandidateRuntime(), forward)
	if err != nil {
		return zero, err
	}
	if err := executionplan.ValidateBackingInstanceRuntimeHost(runtime, hostID); err != nil {
		return zero, err
	}
	var pin *backingchange.PostgresReplicationRuntimePin
	if len(replication) > 0 {
		pin = replication[0]
	}
	observed, err := executionplan.OpenPostgresRollbackOriginalPredecessorFromVolumeDirectory(
		delivery.GetPriorRuntime(),
		forward,
		hostID,
		runtime.GetCompose().GetAuthorizedVolumeDir(),
		prior,
		pin,
	)
	if err != nil {
		return zero, err
	}
	if observed != prior {
		return zero, invalidNativePostgresRollback()
	}
	return PostgresRollbackInspectionMaterial{CandidateRuntime: slices.Clone(delivery.GetCandidateRuntime()),
		PriorRuntime: slices.Clone(delivery.GetPriorRuntime())}, nil
}
