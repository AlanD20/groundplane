package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type ManagedPostgresOriginalRecoveryDelivery struct {
	Recovery   ManagedPostgresOriginalRecovery
	Private    ManagedPostgresOriginalPrivateStage
	Artifact   []byte
	Resume     executionplan.ManagedOriginalRecoveryResume
	Conditions []keyvalue.Condition
}

// ReadManagedPostgresOriginalRecoveryDelivery opens the earliest unresolved
// stage under the same retained attempt. A consumed candidate Start belongs
// to forward readback and cannot enter this recovery sequence.
func (repository *Repository) ReadManagedPostgresOriginalRecoveryDelivery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (ManagedPostgresOriginalRecoveryDelivery, error) {
	var zero ManagedPostgresOriginalRecoveryDelivery
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if !isManagedOriginalRecoveryState(loaded.state) || loaded.view.Attempt.Attempt.FinishedAt != nil {
		return zero, nil
	}
	actionKey, policyKey := managedOriginalPolicyKeys(ref)
	keys := []string{
		postgresCandidateStartKey(ref.WorkID),
		managedOriginalRetiredKey(ref),
		managedOriginalRestartKey(ref),
		managedOriginalRunningKey(ref),
		actionKey,
		policyKey,
		managedOriginalPublicationKey(ref),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil || rows[6] != nil {
		return zero, nil
	}
	seenMissing := false
	for _, row := range rows[1:6] {
		if row == nil {
			seenMissing = true
		} else if seenMissing {
			return zero, conflict("Managed PostgreSQL original recovery history lost an earlier required stage")
		}
	}
	scope, err := repository.readManagedPostgresOriginalRecovery(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	result := ManagedPostgresOriginalRecoveryDelivery{Recovery: scope}
	keep := false
	defer func() {
		if !keep {
			clearInterruptedPostgresServingInputs(scope.Inputs)
			clear(result.Artifact)
		}
	}()
	guards := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		guards[index] = keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[index])}
	}
	if rows[1] == nil {
		result.Private, err = repository.ReadManagedPostgresOriginalPrivateStage(ctx, ref, revision, replacement, at)
		if err != nil {
			return zero, err
		}
		result.Conditions, err = keyvalue.MergeExactGuards(result.Private.Conditions, guards)
		keep = err == nil
		return result, err
	}
	retired, retiredRevision, retiredGuards, err := repository.readManagedPostgresOriginalRetired(
		ctx,
		ref,
		revision,
		scope,
		replacement,
		at,
	)
	if err != nil {
		return zero, err
	}
	artifact, err := repository.readManagedPostgresOriginalArtifact(ctx, revision, scope)
	if err != nil {
		return zero, err
	}
	result.Artifact = artifact.Artifact
	result.Resume.Retired = executionplan.ManagedOriginalRetired{
		CleanupRevision: retired.CleanupRevision, Observation: managedOriginalRetirementWire(retired.Observation), Private: retired.Private}
	result.Resume.RetiredRevision = retiredRevision
	guards, err = JoinPostgresCredentialReadConditions(artifact.Conditions, guards, retiredGuards)
	if err != nil {
		return zero, err
	}
	if rows[2] != nil {
		start, err := repository.PrepareManagedPostgresOriginalRestart(ctx, ref, revision, replacement, nil, at)
		if err != nil {
			return zero, err
		}
		preflight := start.Preflight
		result.Resume.Start = &executionplan.ManagedOriginalStartGrant{
			Preflight: executionplan.ManagedOriginalStartPreflight{
				RetiredRevision: preflight.RetiredRevision, FenceRevision: preflight.FenceRevision, PhaseRevision: preflight.PhaseRevision,
				Fence: managedOriginalFenceWire(preflight.Fenced), ObservedAt: preflight.ObservedAt},
			AdmittedBy: start.AdmittedBy,
			AdmittedAt: start.AdmittedAt,
			ExpiresAt:  start.ExpiresAt,
			Replay:     true,
		}
		result.Resume.StartRevision = start.ReplayRevision
		guards, err = JoinPostgresCredentialReadConditions(guards, start.Change.Conditions)
		if err != nil {
			return zero, err
		}
	}
	if rows[3] != nil {
		basis, err := repository.readManagedPostgresOriginalPolicyBasis(ctx, ref, revision, replacement, at)
		if err != nil {
			return zero, err
		}
		result.Resume.Running = &executionplan.ManagedOriginalRunning{}
		*result.Resume.Running = executionplan.ManagedOriginalRunning(basis.running)
		result.Resume.RunningRevision = basis.runningRevision
		guards, err = JoinPostgresCredentialReadConditions(guards, basis.guards)
		if err != nil {
			return zero, err
		}
		if row := rows[4]; row != nil {
			action, err := openManagedOriginalPolicyAction(row, actionKey, revision, ref, basis, replacement, at)
			if err != nil {
				return zero, err
			}
			result.Resume.Policy = &executionplan.ManagedOriginalPolicyGrant{RunningRevision: basis.runningRevision,
				RunningEvidence: basis.running.Evidence, Policy: action.Policy, AdmittedAt: action.AdmittedAt, ExpiresAt: action.ExpiresAt, Replay: true}
			result.Resume.PolicyAction = row.ModRevision
		}
	}
	result.Resume.PolicyRevision = rollbackOptionalRevision(rows[5])
	result.Conditions, keep = guards, true
	return result, nil
}

func managedOriginalFenceWire(fence PostgresFencePresent) executionplan.PostgresRollbackFencedRuntime {
	return executionplan.PostgresRollbackFencedRuntime{ContainerID: fence.ContainerID, StartedAt: fence.StartedAt,
		FinishedAt: fence.FinishedAt, Storage: fence.Storage}
}

func managedOriginalRetirementWire(
	observed ManagedPostgresOriginalRetirementObservation,
) executionplan.ManagedOriginalRetirementObservation {
	return executionplan.ManagedOriginalRetirementObservation{
		Candidate:       observed.Candidate,
		Fence:           managedOriginalFenceWire(observed.Fenced),
		CandidateAbsent: observed.CandidateAbsent,
		VolumeAbsent:    observed.VolumeAbsent,
		DirectoryAbsent: observed.DirectoryAbsent,
		EndpointEpoch:   observed.EndpointEpoch,
		ConfigSHA256:    observed.ConfigSHA256,
		ObservedAt:      observed.ObservedAt,
	}
}

type ManagedPostgresOriginalPrivateStage struct {
	Launch         *agentpb.BackingChangeCandidateLaunch
	LaunchRevision int64
	Shutdown       executionplan.PostgresShutdownObservation
	Conditions     []keyvalue.Condition
}

// ReadManagedPostgresOriginalPrivateStage reopens the isolated restore
// helper and source snapshot for the Agent that owns candidate retirement.
// The old attempt must still have its exact fenced checkpoint and retained
// application claims.
func (repository *Repository) ReadManagedPostgresOriginalPrivateStage(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (ManagedPostgresOriginalPrivateStage, error) {
	var zero ManagedPostgresOriginalPrivateStage
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	scope, err := repository.readManagedPostgresOriginalRecovery(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	if stopped := scope.logicalPrivate; stopped != nil {
		return ManagedPostgresOriginalPrivateStage{Launch: stopped.launch, LaunchRevision: stopped.launchRevision,
			Shutdown: stopped.shutdown, Conditions: scope.Conditions}, nil
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(scope.Plan, scope.Authority, scope.AuthorityInput,
		replacement.HostID, scope.Inputs.Runtime)
	if err != nil {
		return zero, err
	}
	candidate, _, err := repository.readSealedManagedPostgresVerifiedCandidate(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	stopped, err := repository.readDormantCleanupCheckpoint(
		ctx,
		ref,
		loaded,
		scope.CandidateGrant,
		candidate.PlacementRevision,
		scope.Candidate,
		runtime,
		scope.Inputs,
		at.UTC(),
	)
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(scope.Conditions, stopped.guards)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresOriginalPrivateStage{Launch: stopped.launch, LaunchRevision: stopped.launchRevision,
		Shutdown: stopped.shutdown, Conditions: guards}, nil
}
