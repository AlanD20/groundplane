package backingchange

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func mysqlHandoffKey(workID string, stage agentpb.BackingChangeMySQLHandoffStage) string {
	return CandidateLaunchKey(workID) + "/mysql-handoff/" + stage.String()
}

// PrepareMySQLHandoff requires the exact durable loader before accepting the
// shutdown intent, then every earlier immutable checkpoint in order. It grants
// no serving or startup authority. The caller must fence its Agent session.
func (repository *Repository) PrepareMySQLHandoff(ctx context.Context, ref AttemptRef, revision int64,
	scope *agentpb.BackingChangeLaunchRequest, stage agentpb.BackingChangeMySQLHandoffStage,
	observation *agentpb.BackingChangeMySQLHandoffObservation, at time.Time,
) (PreparedCandidateCheckpoint[string], error) {
	var zero PreparedCandidateCheckpoint[string]
	if !executionplan.IsMySQLHandoffStage(stage) || !scope.GetLookup() {
		return zero, conflict("MySQL storage handoff requires an exact candidate grant")
	}
	loader, err := repository.PrepareMySQLLoader(ctx, ref, revision, scope, nil, at)
	if err != nil {
		return zero, err
	}
	if loader.Observation == nil || loader.ReplayRevision <= scope.GetGrantRevision() {
		return zero, conflict("MySQL storage handoff requires its acknowledged isolated loader")
	}
	launch, err := repository.PrepareCandidateLaunch(ctx, ref, revision, scope, at)
	if err != nil {
		return zero, err
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(
		inputs.Artifact,
		*loaded.state.Plan.RestoreArtifact,
	)
	if err != nil {
		return zero, err
	}
	authority := mySQLHandoffAuthority{boot: launch.Launch, loader: *loader.Observation,
		catalog: hex.EncodeToString(artifact.GetArchive().GetCatalogInventorySha256()),
		plan:    loaded.state.Plan, at: at, deadline: loaded.view.Attempt.Attempt.Deadline}
	parent, guarded := loader.ReplayRevision, loader.Change
	if len(inputs.Access) != 0 {
		runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, loaded.state.Plan)
		if err != nil {
			return zero, err
		}
		proof, proofGuard, accessGuards, err := repository.readMySQLHandoffAccessProof(
			ctx,
			ref,
			loaded,
			inputs,
			scope.GetGrantRevision(),
			launch.LaunchRevision,
			loader.ReplayRevision,
			mySQLInstanceAccessCandidate{
				launch:   launch.Launch,
				loader:   *loader.Observation,
				artifact: artifact,
				runtime:  runtime,
			},
			at,
		)
		if err != nil {
			return zero, err
		}
		guarded.Conditions, err = JoinPostgresCredentialReadConditions(guarded.Conditions,
			[]keyvalue.Condition{inputGuard, proofGuard}, accessGuards)
		if err != nil {
			return zero, err
		}
		authority.access, parent = &proof.Observation, proofGuard.ModRevision
	}
	return repository.prepareMySQLHandoffChain(ctx, ref.WorkID, revision, parent, guarded,
		stage, observation, authority)
}

func (repository *Repository) prepareMySQLHandoffChain(
	ctx context.Context,
	workID string,
	revision, parent int64,
	change workqueue.Change,
	stage agentpb.BackingChangeMySQLHandoffStage,
	observation *agentpb.BackingChangeMySQLHandoffObservation,
	authority mySQLHandoffAuthority,
) (PreparedCandidateCheckpoint[string], error) {
	var zero PreparedCandidateCheckpoint[string]
	for step := executionplan.MySQLShutdownIntent; step <= stage; step++ {
		var submitted *string
		if step == stage && observation != nil {
			encoded, err := executionplan.MySQLHandoffEvidence(stage, observation)
			if err != nil {
				return zero, err
			}
			submitted = &encoded
		}
		prepared, err := prepareCandidateCheckpoint(ctx, repository, change, mysqlHandoffKey(workID, step),
			revision, parent, submitted, func(encoded string) error { return authority.decode(step, encoded) })
		if err != nil {
			return zero, err
		}
		if step == stage {
			return prepared, nil
		}
		if prepared.Observation == nil || prepared.ReplayRevision <= parent {
			return zero, conflict("MySQL storage handoff is missing its original preceding proof")
		}
		change, parent = prepared.Change, prepared.ReplayRevision
	}
	return zero, conflict("MySQL storage handoff stage is unknown")
}

type mySQLHandoffAuthority struct {
	boot         *agentpb.BackingChangeCandidateLaunch
	loader       executionplan.MySQLLoaderObservation
	catalog      string
	plan         backingchange.Plan
	at, deadline time.Time
	access       *MySQLInstanceAccessObservation
	source       *agentpb.BackingChangeMySQLShutdownIntent
	target       *agentpb.BackingChangeMySQLTransferIntent
}

func (authority *mySQLHandoffAuthority) decode(stage agentpb.BackingChangeMySQLHandoffStage, encoded string) error {
	wire, err := executionplan.OpenMySQLHandoffEvidence(stage, encoded)
	if err != nil {
		return err
	}
	return authority.validate(stage, wire)
}

func (authority *mySQLHandoffAuthority) validate(
	stage agentpb.BackingChangeMySQLHandoffStage,
	wire *agentpb.BackingChangeMySQLHandoffObservation,
) error {
	switch stage {
	case executionplan.MySQLShutdownIntent:
		intent := wire.GetShutdownIntent()
		if intent.GetCandidateId() != authority.boot.GetContainerId() ||
			intent.GetSourceVolume() != authority.boot.GetMysql().GetDataVolume() ||
			intent.GetLoaderId() != authority.loader.HelperID ||
			hex.EncodeToString(intent.GetCatalogSha256()) != authority.catalog {
			return conflict("MySQL shutdown intent differs from the original boot, loader or restored catalog")
		}
		if authority.access != nil &&
			(intent.GetSourceDevice() != authority.access.DataDevice || intent.GetSourceInode() != authority.access.DataInode) {
			return conflict("MySQL shutdown intent uses a different inode from the reconciled consumer cohort")
		}
		authority.source = intent
	case executionplan.MySQLCleanStop:
		stop := wire.GetCleanStop()
		finished := time.Unix(0, stop.GetFinishedAtUnixNano())
		if authority.source == nil || !finished.After(time.Unix(0, authority.loader.StartedAtUnixNano)) ||
			finished.After(authority.at) || !finished.Before(authority.deadline) {
			return conflict("MySQL clean shutdown proof is outside the original candidate generation")
		}
	case executionplan.MySQLTransferIntent:
		intent := wire.GetTransferIntent()
		if authority.source == nil ||
			intent.GetDevice() == authority.source.GetSourceDevice() &&
				intent.GetInode() == authority.source.GetSourceInode() {
			return conflict("MySQL transfer intent aliases the isolated source inode")
		}
		authority.target = intent
	case executionplan.MySQLTransferred:
		transfer := wire.GetTransferred()
		if authority.target == nil ||
			transfer.GetDockerVolume() != executionplan.MySQLCandidateManagedVolume(authority.plan) ||
			transfer.GetServerUuid() != authority.loader.ServerUUID ||
			transfer.GetTargetDevice() != authority.target.GetDevice() ||
			transfer.GetTargetInode() != authority.target.GetInode() {
			return conflict("MySQL transferred tree differs from its approved destination, instance or durable inode")
		}
	}
	return nil
}
