package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (workers *executionWorkers) runInterruptedLogicalCleanup(
	ctx context.Context,
	session *backingChangeSession,
	authority backupruntime.InterruptedPostgresLogicalCandidateAuthority,
	input executionplan.InterruptedPostgresLogicalCandidateDelivery,
	staging *backupruntime.Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	job *interruptedLogicalPostgresExecution,
) (*agentpb.BackingChangePostgresLogicalInterruptionReport, error) {
	if err := staging.RequireInstanceRestoreSourceReleased(authority.Forward, authority.Plan.RecoveryPoint); err != nil {
		return nil, err
	}
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresLogicalCleanupRequest{
		BackingChangePostgresLogicalCleanupRequest: job.cleanupRequest,
	}}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	var wire *agentpb.BackingChangePostgresLogicalCleanupGrant
	select {
	case wire = <-job.cleanupGrant:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	grant, err := executionplan.OpenInterruptedPostgresLogicalCleanupGrant(
		wire,
		job.cleanupRequest,
		input.CleanupObservation,
	)
	if err != nil {
		return nil, err
	}
	if grant.Replay && time.Now().Before(grant.ExpiresAt) {
		timer := time.NewTimer(time.Until(grant.ExpiresAt))
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	final, err := backupruntime.RetireInterruptedPostgresLogicalCandidate(
		ctx, authority, grant, input.PriorRuntime, session.volumeRoot, staging, stages, postgres)
	if err != nil {
		return nil, err
	}
	workers.mu.Lock()
	job.cleanupRevision = grant.Revision
	workers.mu.Unlock()
	return executionplan.EncodeInterruptedPostgresLogicalCleanupResult(job.scope, final)
}

func (workers *executionWorkers) acceptInterruptedLogicalCleanupGrant(
	wire *agentpb.BackingChangePostgresLogicalCleanupGrant,
) error {
	request := wire.GetRequest()
	forward, err := executionplan.OpenInterruptedPostgresLogicalCleanupRequest(request, workers.identity)
	if err != nil || executionplan.RejectUnknown(wire) != nil ||
		wire.GetGrantRevision() <= request.GetObservationRevision() {
		return invalidInterruptedPostgresCleanup()
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[forward.WorkItemID].interruptedLogicalPostgres
	if job == nil || job.cleanupRequest == nil || !proto.Equal(job.cleanupRequest, request) {
		return invalidInterruptedPostgresCleanup()
	}
	select {
	case job.cleanupGrant <- proto.CloneOf(wire):
		return nil
	default:
		return invalidInterruptedPostgresCleanup()
	}
}
