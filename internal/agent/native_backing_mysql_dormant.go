package agent

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// prepareDirectMySQLDormant forms only the candidate checkpoint. After any
// possible Compose binding, reload the durable adoption without running the
// earlier unbound storage transfer path again.
func (exchange *nativeExchange) prepareDirectMySQLDormant(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	staging *backupruntime.Staging,
	compose *composehelpercontainer.Executor,
	volumeRoot string,
) (executionplan.DormantBackingCandidate, error) {
	var zero executionplan.DormantBackingCandidate
	if ctx == nil || exchange == nil || staging == nil || compose == nil {
		return zero, invalidDirectMySQLCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	effect, err := directMySQLCandidateEffect(bound, started, time.Now())
	if err != nil {
		return zero, err
	}
	target, err := mySQLCandidateTransferTarget(bound, volumeRoot)
	if err != nil {
		return zero, err
	}
	scoped, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	revision, replay, err := exchange.BackingChangeGrant(scoped, started, effect)
	if err != nil {
		return zero, err
	}
	if bound.PendingGrantRevision != 0 && (!replay || revision != bound.PendingGrantRevision) {
		return zero, invalidDirectMySQLCandidate()
	}
	stage := func(ctx context.Context, step agentpb.BackingChangeMySQLHandoffStage, proof *agentpb.BackingChangeMySQLHandoffObservation) (*agentpb.BackingChangeMySQLHandoffObservation, error) {
		return exchange.mySQLHandoffCheckpoint(ctx, started, effect, revision, step, proof)
	}
	adopted, err := exchange.lookupMySQLDormantAdoption(scoped, started, effect, revision, bound, target, stage)
	if err != nil {
		return zero, err
	}
	if adopted == nil {
		if _, err := exchange.PrepareDirectMySQLCandidateHandoff(scoped, assignment, started, staging, volumeRoot); err != nil {
			return zero, err
		}
		adopted, err = exchange.lookupMySQLDormantAdoption(scoped, started, effect, revision, bound, target, stage)
		if err != nil {
			return zero, err
		}
		if adopted == nil {
			return zero, invalidMySQLHandoffReply()
		}
	}
	if err := staging.RequireInstanceRestoreSourceReleased(started, adopted.Request.PointID); err != nil {
		return zero, err
	}
	recorded, err := exchange.mySQLDormantCheckpoint(scoped, started, effect, revision, nil)
	if err != nil {
		return zero, err
	}
	observed, err := compose.ExecuteMySQLDormant(
		scoped,
		exchange.identity,
		assignment,
		composehelpercontainer.MySQLDormantExecution{
			Started: started, Effect: effect, GrantRevision: revision, VolumeRoot: volumeRoot,
			Origin: adopted.Request, Adopted: adopted.Evidence, Recorded: recorded,
		},
	)
	if err != nil {
		return zero, err
	}
	ack, err := exchange.mySQLDormantCheckpoint(scoped, started, effect, revision, &observed)
	if err != nil {
		return zero, err
	}
	if ack == nil || *ack != observed {
		return zero, invalidMySQLHandoffReply()
	}
	return observed, nil
}

type retainedMySQLAdoption struct {
	Request  mysqlrestorecandidate.Request
	Evidence mysqlrestorecandidate.StorageTransferEvidence
}

func (exchange *nativeExchange) lookupMySQLDormantAdoption(
	ctx context.Context,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	bound executionplan.BoundBackingChange,
	target mysqlrestorecandidate.StorageTarget,
	checkpoint mySQLHandoffCheckpointExchange,
) (*retainedMySQLAdoption, error) {
	retained, err := exchange.lookupMySQLHandoff(ctx, started, effect, revision, bound, checkpoint)
	if err != nil || retained == nil {
		return nil, err
	}
	return readMySQLDormantAdoption(ctx, *retained, target, checkpoint)
}

func readMySQLDormantAdoption(
	ctx context.Context,
	retained retainedMySQLHandoff,
	target mysqlrestorecandidate.StorageTarget,
	checkpoint mySQLHandoffCheckpointExchange,
) (*retainedMySQLAdoption, error) {
	stop, err := checkpoint(ctx, executionplan.MySQLCleanStop, nil)
	if err != nil || stop == nil {
		return nil, err
	}
	intent, err := checkpoint(ctx, executionplan.MySQLTransferIntent, nil)
	if err != nil || intent == nil {
		return nil, err
	}
	saved, err := checkpoint(ctx, executionplan.MySQLTransferred, nil)
	if err != nil || saved == nil {
		return nil, err
	}
	return openRetainedMySQLAdoption(
		retained,
		target,
		stop.GetCleanStop(),
		intent.GetTransferIntent(),
		saved.GetTransferred(),
	)
}

func openRetainedMySQLAdoption(retained retainedMySQLHandoff, target mysqlrestorecandidate.StorageTarget,
	stopProof *agentpb.BackingChangeMySQLCleanStop, transfer *agentpb.BackingChangeMySQLTransferIntent,
	adopted *agentpb.BackingChangeMySQLTransferred,
) (*retainedMySQLAdoption, error) {
	source := retained.intent
	finished := time.Unix(0, stopProof.GetFinishedAtUnixNano()).UTC()
	if transfer.GetDevice() == 0 || transfer.GetInode() == 0 ||
		(transfer.GetDevice() == source.Storage.Device && transfer.GetInode() == source.Storage.Inode) ||
		len(
			stopProof.GetShutdownLogSha256(),
		) != sha256.Size || !finished.After(source.Restored.Boot.Runtime.StartedAt) {
		return nil, invalidMySQLHandoffReply()
	}
	handoff := mysqlrestorecandidate.HandoffEvidence{Intent: source, FinishedAt: finished,
		ShutdownLogHash: [sha256.Size]byte(stopProof.GetShutdownLogSha256()), RequiresManagedVolumeTransfer: true}
	evidence, err := openTransferredMySQLStorage(
		mysqlrestorecandidate.StorageTransferIntent{Target: target, Source: handoff,
			Device: transfer.GetDevice(), Inode: transfer.GetInode()},
		&agentpb.BackingChangeMySQLHandoffObservation{
			Evidence: &agentpb.BackingChangeMySQLHandoffObservation_Transferred{Transferred: adopted},
		},
	)
	if err != nil {
		return nil, err
	}
	return &retainedMySQLAdoption{Request: retained.request, Evidence: evidence}, nil
}
