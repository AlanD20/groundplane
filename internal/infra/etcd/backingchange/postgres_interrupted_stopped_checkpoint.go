package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresRetirementStoppedCheckpoint struct {
	launch           *agentpb.BackingChangeCandidateLaunch
	recovery         executionplan.PostgresRecoveryObservation
	shutdown         executionplan.PostgresShutdownObservation
	launchRevision   int64
	recoveryRevision int64
	accessRevision   int64
	shutdownRevision int64
	guards           []keyvalue.Condition
}

func (repository *Repository) readPostgresRetirementStoppedCheckpoint(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	effect change.Effect,
	grantRevision int64,
	runtime *agentpb.BackingInstanceRuntime,
	inputs InstanceInputs,
	at time.Time,
) (postgresRetirementStoppedCheckpoint, error) {
	var zero postgresRetirementStoppedCheckpoint
	revision, attempt := loaded.view.Work.ReadRevision, loaded.view.Attempt.Attempt
	grantKey, launchKey := GrantKey(ref.WorkID, 1), CandidateLaunchKey(ref.WorkID)
	recoveryKey, shutdownKey := launchKey+"/postgres-recovery", launchKey+"/postgres-shutdown"
	records, err := repository.readExact(ctx, revision, grantKey, launchKey, recoveryKey, shutdownKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(records)
	initial, err := decode[storedGrant](grantKind, records[0], grantKey, revision)
	if err != nil || records[0].Version != 1 || records[0].ModRevision != grantRevision ||
		initial != (storedGrant{Attempt: ref, Effect: effect}) {
		return zero, conflict("PostgreSQL stopped cleanup requires the original durable candidate grant")
	}
	plan := loaded.state.Plan
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(attempt, plan, effect, inputs.Artifact)
	if err != nil {
		return zero, err
	}
	var launch *agentpb.BackingChangeCandidateLaunch
	var launchRevision int64
	if plan.Operation == change.ReplaceWithDatabase {
		launch, err = openInterruptedPostgresLogicalLaunch(
			records[1],
			launchKey,
			grantRevision,
			revision,
			attempt,
			plan,
			artifact,
		)
		if err == nil {
			launchRevision = records[1].ModRevision
		}
	} else {
		launch, launchRevision, err = readPostgresCleanupLaunch(records[1], launchKey, grantRevision, revision, attempt)
	}
	if err != nil || launchRevision <= grantRevision {
		return zero, conflict("PostgreSQL stopped cleanup requires its original exact launch")
	}
	recovery, err := readCandidateCheckpoint[executionplan.PostgresRecoveryObservation](
		records[2],
		recoveryKey,
		launchRevision,
		revision,
	)
	if err != nil {
		return zero, err
	}
	recoveryRevision := records[2].ModRevision
	shutdown, err := readCandidateCheckpoint[executionplan.PostgresShutdownObservation](
		records[3],
		shutdownKey,
		recoveryRevision,
		revision,
	)
	if err != nil {
		return zero, err
	}
	if plan.Operation == change.ReplaceWithDatabase {
		err = executionplan.ValidatePostgresLogicalRecoveryObservation(recovery, launch, attempt, runtime, at)
	} else {
		err = executionplan.ValidatePostgresRecoveryObservation(recovery, launch, attempt, artifact.GetArchive(), runtime, at)
	}
	if err != nil ||
		executionplan.ValidatePostgresShutdownObservation(shutdown, recovery, attempt.Deadline, at) != nil {
		return zero, conflict("PostgreSQL stopped cleanup requires the original private process and clean stop")
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return zero, err
	}
	request := &agentpb.BackingChangeLaunchRequest{Attempt: identity, EffectSequence: 1, GrantRevision: grantRevision,
		Action: &agentpb.BackingChangeLaunchRequest_Lookup{Lookup: true}}
	access, err := repository.requirePostgresCandidateAccessProof(
		ctx,
		ref,
		revision,
		request,
		PreparedCandidateCheckpoint[executionplan.PostgresRecoveryObservation]{
			Observation:    &recovery,
			ReplayRevision: recoveryRevision,
		},
	)
	if err != nil {
		return zero, err
	}
	shutdownRevision := records[3].ModRevision
	if access.ModRevision >= shutdownRevision {
		return zero, conflict("PostgreSQL stopped cleanup access evidence does not precede the clean stop")
	}
	grantGuard := keyvalue.Condition{Key: grantKey, ModRevision: grantRevision}
	source, err := repository.PrepareInstanceRestoreSourceIndex(ctx, ref, revision, PreparedInstanceGrant{
		PreparedGrant: PreparedGrant{Change: workqueue.Change{Conditions: []keyvalue.Condition{grantGuard}},
			Effect: effect, ReplayRevision: grantRevision}, Inputs: inputs,
	})
	if err != nil {
		return zero, err
	}
	guards := []keyvalue.Condition{grantGuard, {Key: launchKey, ModRevision: launchRevision},
		{Key: recoveryKey, ModRevision: recoveryRevision}, access, {Key: shutdownKey, ModRevision: shutdownRevision}}
	return postgresRetirementStoppedCheckpoint{
		launch:           launch,
		recovery:         recovery,
		shutdown:         shutdown,
		launchRevision:   launchRevision,
		recoveryRevision: recoveryRevision,
		accessRevision:   access.ModRevision,
		shutdownRevision: shutdownRevision,
		guards:           append(guards, source.Conditions...),
	}, nil
}
