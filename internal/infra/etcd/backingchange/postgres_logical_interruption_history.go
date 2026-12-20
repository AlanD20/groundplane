package backingchange

import (
	"bytes"
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type postgresLogicalInterruptionHistory struct {
	launch         *agentpb.BackingChangeCandidateLaunch
	launchRevision int64
	imported       *executionplan.PostgresRecoveryObservation
	importRevision int64
	guards         []keyvalue.Condition
}

func (repository *Repository) readPostgresLogicalInterruptionHistory(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	inputs InstanceInputs,
	endpoint *change.ManagedEndpointAuthority,
	endpointInput workexecution.Input,
	at time.Time,
) (postgresLogicalInterruptionHistory, error) {
	var zero postgresLogicalInterruptionHistory
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	grantRevision, effect := loaded.stateRevision, *loaded.state.Cutover.Pending
	grantKey, launchKey := GrantKey(workID, 1), CandidateLaunchKey(workID)
	importKey := launchKey + "/postgres-recovery"
	keys := []string{grantKey, launchKey, importKey, postgresAccessProofKey(workID), launchKey + "/postgres-shutdown",
		postgresDormantKey(workID), ReceiptKey(workID, 1), postgresInterruptedAdoptedObservationKey(ref)}
	keys = append(keys, postgresCleanupCutoverAbsenceKeys(ref)...)
	if loaded.state.Plan.Mode == change.Managed {
		keys = append(keys, managedPostgresPlacementEffectKeys(workID)...)
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		guards[index].Key = key
		if row := rows[index]; row != nil {
			if index > 2 {
				return zero, invalidPostgresLogicalInterruption()
			}
			guards[index].ModRevision = row.ModRevision
		}
	}
	original, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != grantRevision ||
		original != (storedGrant{Attempt: ref, Effect: effect}) {
		return zero, invalidPostgresLogicalInterruption()
	}
	attempt, plan := loaded.view.Attempt.Attempt, loaded.state.Plan
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(attempt, plan, effect, inputs.Artifact)
	if err != nil {
		return zero, err
	}
	launch, err := openInterruptedPostgresLogicalLaunch(
		rows[1],
		launchKey,
		grantRevision,
		revision,
		attempt,
		plan,
		artifact,
	)
	if err != nil {
		return zero, err
	}
	runtime, err := validatePostgresLogicalInterruptionIsolation(ref, plan, inputs, endpoint, endpointInput, launch)
	if err != nil {
		return zero, err
	}
	result := postgresLogicalInterruptionHistory{launch: launch, launchRevision: rows[1].ModRevision}
	if rows[2] != nil {
		imported, err := readCandidateCheckpoint[executionplan.PostgresRecoveryObservation](
			rows[2],
			importKey,
			result.launchRevision,
			revision,
		)
		if err != nil ||
			executionplan.ValidatePostgresLogicalRecoveryObservation(imported, launch, attempt, runtime, at) != nil {
			return zero, invalidPostgresLogicalInterruption()
		}
		result.imported, result.importRevision = &imported, rows[2].ModRevision
	}
	source, err := repository.PrepareInstanceRestoreSourceIndex(ctx, ref, revision, PreparedInstanceGrant{
		PreparedGrant: PreparedGrant{
			Change:         workqueue.Change{Conditions: guards},
			Effect:         effect,
			ReplayRevision: grantRevision,
		}, Inputs: inputs,
	})
	if err != nil {
		return zero, err
	}
	result.guards, err = keyvalue.MergeExactGuards(guards, source.Conditions)
	return result, err
}

func openInterruptedPostgresLogicalLaunch(value *keyvalue.KeyValue, key string, grant, revision int64,
	attempt workexecution.Attempt, plan change.Plan, artifact *agentpb.BackupInstanceRestoreArtifact,
) (*agentpb.BackingChangeCandidateLaunch, error) {
	if value == nil || value.Key != key || value.Version != 1 || value.ModRevision <= grant ||
		value.ModRevision > revision ||
		len(value.Value) == 0 ||
		len(value.Value) > maximumCandidateLaunchBytes {
		return nil, invalidPostgresLogicalInterruption()
	}
	launch := &agentpb.BackingChangeCandidateLaunch{}
	if err := proto.Unmarshal(value.Value, launch); err != nil {
		return nil, invalidPostgresLogicalInterruption()
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(launch)
	if err != nil || !bytes.Equal(raw, value.Value) {
		return nil, invalidPostgresLogicalInterruption()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	request := &agentpb.BackingChangeLaunchRequest{Attempt: identity, EffectSequence: 1, GrantRevision: grant,
		Action: &agentpb.BackingChangeLaunchRequest_Record{Record: launch}}
	if err := executionplan.ValidateBackingChangeLogicalLaunch(request, attempt, plan, artifact); err != nil {
		return nil, err
	}
	return launch, nil
}

func validatePostgresLogicalInterruptionIsolation(
	ref AttemptRef,
	plan change.Plan,
	inputs InstanceInputs,
	endpoint *change.ManagedEndpointAuthority,
	endpointInput workexecution.Input,
	launch *agentpb.BackingChangeCandidateLaunch,
) (*agentpb.BackingInstanceRuntime, error) {
	if endpoint != nil {
		runtime, err := executionplan.OpenManagedPostgresPreparation(
			plan,
			*endpoint,
			endpointInput,
			ref.Executor.HostID,
			inputs.Runtime,
		)
		if err != nil {
			return nil, err
		}
		prior, err := executionplan.OpenManagedPostgresPredecessor(plan, *endpoint, inputs.PriorRuntime)
		if err != nil {
			return nil, err
		}
		logical := launch.GetPostgresLogical()
		stage := change.PostgresStorageIdentity{Device: logical.GetPayloadDevice(), Inode: logical.GetPayloadInode()}
		if launch.GetContainerId() == prior.Primary.ContainerID || launch.GetContainerId() == prior.Proxy.ContainerID ||
			stage == prior.PrimaryStorage {
			return nil, invalidPostgresLogicalInterruption()
		}
		return runtime, nil
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, plan)
	if err != nil {
		return nil, err
	}
	prior, err := executionplan.OpenBackingInstancePredecessorFromVolumeDirectory(
		inputs.PriorRuntime, plan, ref.Executor.HostID, runtime.GetCompose().GetAuthorizedVolumeDir())
	if err != nil {
		return nil, err
	}
	if launch.GetContainerId() == prior.Target.ContainerID {
		return nil, invalidPostgresLogicalInterruption()
	}
	return runtime, nil
}
