package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// readPostgresCandidateCleanupResult verifies the co-committed cleanup proof
// even after retirement has removed the terminal attempt and its checkpoint.
func (repository *Repository) readPostgresCandidateCleanupResult(ctx context.Context, view workqueue.View,
	state storedState, stateRevision int64, ref AttemptRef,
) (storedPostgresInterruptedCleanupResult, []keyvalue.Condition, error) {
	var zero storedPostgresInterruptedCleanupResult
	item, revision := view.Item.Item, view.ReadRevision
	cutover := state.Cutover
	managed := state.Plan.Mode == change.Managed
	if state.Attempt == nil || *state.Attempt != ref || ref.validate() != nil || ref.WorkID != item.ID ||
		ref.TaskID != item.TaskID ||
		item.Phase != workexecution.Settled ||
		item.Cleanup != workexecution.CleanupNone ||
		item.ActiveAttemptID != "" ||
		!validRollbackZeroEffectOutcome(item.Outcome) ||
		item.Result == nil ||
		(!managed && state.Plan.Mode != change.Direct) ||
		(state.Plan.Operation != change.RestoreInstance && state.Plan.Operation != change.ReplaceWithDatabase) ||
		len(cutover.Receipts) != 0 ||
		cutover.Pending == nil ||
		cutover.Pending.Step != change.VerifyCandidate ||
		cutover.Pending.Sequence != 1 {
		return zero, nil, conflict("PostgreSQL candidate history requires a settled pre-fence cleanup")
	}
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		state.Plan.RecoveryPoint,
	)
	if err != nil {
		return zero, nil, err
	}
	resultKey := postgresInterruptedCleanupResultKey(ref)
	resultRows, err := repository.readExact(ctx, revision, resultKey)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(resultRows)
	row := resultRows[0]
	result, err := decode[storedPostgresInterruptedCleanupResult](
		postgresInterruptedCleanupResultKind,
		row,
		resultKey,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision != view.Item.Revision || result.Attempt != ref ||
		result.Plan != cutover.Plan || result.Outcome != item.Outcome || *item.Result != evidence(row.Value, cutover.Plan) ||
		!recordcodec.IsCanonicalUTC(result.RecordedAt) || result.Readback.ObservedAt.After(result.RecordedAt) ||
		result.Replacement.Validate() != nil || result.Replacement.Executor != workexecution.Agent ||
		result.Replacement.HostID != ref.Executor.HostID || result.Replacement.Generation <= ref.Executor.Generation {
		return zero, nil, conflict("PostgreSQL candidate cleanup was not committed with terminal work")
	}
	logical := state.Plan.Operation == change.ReplaceWithDatabase
	if logical && result.LogicalLaunchRevision > 0 {
		guards, err := repository.readPostgresLogicalCleanupTerminal(ctx, view, state, stateRevision, result)
		return result, append(guards, keyvalue.Condition{Key: resultKey, ModRevision: row.ModRevision}), err
	}
	if result.LogicalObservationRevision != 0 || result.LogicalLaunchRevision != 0 ||
		result.LogicalImportRevision != 0 ||
		result.LogicalPayload != (change.PostgresStorageIdentity{}) {
		return zero, nil, conflict("PostgreSQL candidate cleanup retained conflicting logical launch authority")
	}
	if logical && (result.Adopted != nil || result.AdoptionDestinationAbsent || result.ShutdownRevision != 0 ||
		result.TransferRevision != 0 || result.RetirementRevision != 0 || result.PlacementRevision != 0) {
		return zero, nil, invalidPostgresLogicalInterruption()
	}
	if (result.ShutdownRevision > 0) != (result.AdoptionDestinationAbsent || result.Adopted != nil) ||
		result.ShutdownRevision < 0 || result.TransferRevision < 0 || result.RetirementRevision < 0 ||
		result.PlacementRevision < 0 ||
		result.PlacementRevision != 0 &&
			(result.TransferRevision == 0 || result.PlacementRevision <= result.TransferRevision ||
				result.RetirementRevision <= result.PlacementRevision) ||
		result.RetirementRevision != 0 &&
			(result.TransferRevision == 0 || result.RetirementRevision >= view.Item.Revision) ||
		result.TransferRevision != 0 && (!managed || !result.AdoptionDestinationAbsent) ||
		result.AdoptionDestinationAbsent && result.Adopted != nil || managed && result.Adopted != nil {
		return zero, nil, conflict("PostgreSQL candidate cleanup presence proof is inconsistent")
	}
	grantKey := postgresInterruptedCleanupGrantKey(ref, result.Replacement)
	switch {
	case result.Adopted != nil:
		grantKey = postgresInterruptedAdoptedCleanupGrantKey(ref, result.Replacement)
	case result.AdoptionDestinationAbsent:
		grantKey = postgresInterruptedStoppedCleanupGrantKey(ref, result.Replacement)
	}
	keys := []string{grantKey, GrantKey(ref.WorkID, 1), CandidateLaunchKey(ref.WorkID),
		instanceRestoreSourceIndexKey(digest), PostgresServingPublicationKey(ref.WorkID)}
	if managed {
		if result.AdoptionDestinationAbsent {
			keys = append(
				keys,
				managedPostgresVerifiedCandidateKey(ref.WorkID),
				postgresInterruptedAdoptedObservationKey(ref),
			)
		} else {
			keys = append(keys, managedPostgresPrePlacementKeys(ref.WorkID)...)
			keys = append(keys, managedPostgresStoppedStorageRetirementKey(ref))
		}
	}
	if logical {
		keys = append(keys, postgresUnlaunchedLogicalCleanupKeys(ref, result.Replacement)...)
		if !managed {
			keys = append(keys, CandidateLaunchKey(ref.WorkID)+"/postgres-shutdown")
		}
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	for _, row := range rows[5:] {
		if row != nil {
			return zero, nil, conflict(
				"PostgreSQL candidate cleanup must preserve shutdown or placement evidence",
			)
		}
	}
	var endpointInput workexecution.Input
	var managedPlacement *managedStoppedPlacementAuthority
	var managedInputGuards []keyvalue.Condition
	if managed && result.AdoptionDestinationAbsent {
		loaded := snapshot{view: workqueue.ResumeView{Work: view}, state: state, stateRevision: stateRevision}
		inputs, guards, endpoint, reference, err := repository.readPostgresInterruptedCleanupInputs(
			ctx,
			ref,
			revision,
			loaded,
		)
		if err != nil {
			return zero, nil, err
		}
		clearInterruptedPostgresServingInputs(inputs)
		endpointInput, managedInputGuards = reference, guards
		managedPlacement = &managedStoppedPlacementAuthority{
			plan:     state.Plan,
			endpoint: *endpoint,
			effect:   *cutover.Pending,
		}
	}
	grant, stoppedGuards, err := repository.readPostgresTerminalCleanupGrant(
		ctx,
		result,
		rows[0],
		keys[0],
		revision,
		endpointInput,
		managedPlacement,
	)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision >= view.Item.Revision || grant.Attempt != ref ||
		grant.Plan != result.Plan ||
		grant.Replacement != result.Replacement ||
		rows[3] != nil ||
		rows[4] != nil ||
		grant.ReplacementProcess == [16]byte{} ||
		!recordcodec.IsCanonicalUTC(grant.RecordedAt) ||
		result.Readback.ObservedAt.Before(grant.RecordedAt) {
		return zero, nil, conflict("PostgreSQL candidate cleanup result differs from its replacement grant")
	}
	candidate, err := decode[storedGrant](grantKind, rows[1], keys[1], revision)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != stateRevision ||
		grant.CandidateGrantRevision != stateRevision ||
		candidate != (storedGrant{Attempt: ref, Effect: *cutover.Pending}) {
		return zero, nil, conflict("PostgreSQL candidate cleanup changed the retained initial grant")
	}
	var launch agentpb.BackingChangeCandidateLaunch
	if logical && rows[2] != nil || rows[2] != nil &&
		(rows[2].Version != 1 || rows[2].ModRevision != grant.LaunchRevision || grant.LaunchRevision <= stateRevision ||
			grant.LaunchRevision >= rows[0].ModRevision || proto.Unmarshal(rows[2].Value, &launch) != nil || launch.GetPostgres() == nil) ||
		rows[2] == nil && grant.LaunchRevision != 0 {
		return zero, nil, conflict("PostgreSQL candidate cleanup retained a different launch")
	}
	if !matchesPostgresCandidateCleanupReadback(
		result.Readback,
		ref,
		state.Plan,
		stateRevision,
		rows[0].ModRevision,
		launch.GetContainerId(),
	) {
		return zero, nil, conflict("PostgreSQL candidate cleanup lost its exact source and sandbox proof")
	}
	guards := make([]keyvalue.Condition, 1, len(keys)+1)
	guards[0] = keyvalue.Condition{Key: resultKey, ModRevision: row.ModRevision}
	for i, key := range keys {
		guard := keyvalue.Condition{Key: key}
		if rows[i] != nil {
			guard.ModRevision = rows[i].ModRevision
		}
		guards = append(guards, guard)
	}
	return result, append(append(guards, stoppedGuards...), managedInputGuards...), nil
}
