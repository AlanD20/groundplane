package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const interruptedManagedPostgresFenceKind = "backing-change-managed-postgres-interrupted-fence"

type InterruptedManagedPostgresFence struct {
	Forward           workexecution.Attempt
	Plan              change.Plan
	Cutover           change.Cutover
	Authority         change.ManagedEndpointAuthority
	AuthorityInput    workexecution.Input
	Original          change.ManagedPostgresTopology
	GrantRevision     int64
	DisableRevision   int64
	DisableAt         time.Time
	ShutdownRevision  int64
	ShutdownAt        time.Time
	ShutdownExpiresAt time.Time
	Candidate         executionplan.DormantBackingCandidate
	Inputs            InstanceInputs
	Conditions        []keyvalue.Condition
	shutdownTakeover  *managedPostgresFenceShutdown
}

// ReadInterruptedManagedPostgresFence reopens a consumed shutdown for the
// current replacement Agent, or the preflight after restart exclusion alone.
func (repository *Repository) ReadInterruptedManagedPostgresFence(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity,
) (InterruptedManagedPostgresFence, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return InterruptedManagedPostgresFence{}, err
	}
	return repository.readInterruptedManagedPostgresFence(ctx, ref, loaded, replacement)
}

func (repository *Repository) readInterruptedManagedPostgresFence(ctx context.Context, ref AttemptRef, loaded snapshot,
	replacement workexecution.Identity,
) (InterruptedManagedPostgresFence, error) {
	var zero InterruptedManagedPostgresFence
	view, state := loaded.view, loaded.state
	revision := view.Work.ReadRevision
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	if !view.ActiveAttempt || view.Work.Item.Item.Phase != workexecution.Running || attempt.StartedAt == nil ||
		attempt.FinishedAt != nil || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		state.Plan.Mode != change.Managed || !state.Plan.Operation.ReplacesFromRecoveryPoint() ||
		dormantCleanupCheckpointSequence(state) != 3 || checkpoint.Record == nil ||
		checkpoint.Record.Sequence != 3 || checkpoint.Revision != loaded.stateRevision {
		return zero, conflict("Managed PostgreSQL fence readback requires the replaced attempt at its pending fence")
	}
	executor, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	grantKey, receiptKey := GrantKey(ref.WorkID, 2), ReceiptKey(ref.WorkID, 2)
	witnessKey := postgresFenceReceiptKey(ref.WorkID)
	interruptedKey := interruptedManagedPostgresFenceKey(ref.WorkID)
	shutdownKey, disableKey := postgresFenceActionKey(
		ref.WorkID,
		PostgresFenceRequestShutdown,
	), postgresFenceActionKey(
		ref.WorkID,
		PostgresFenceDisableRestart,
	)
	takeoverKey := managedPostgresFenceShutdownKey(ref.WorkID)
	rows, err := repository.readExact(
		ctx,
		revision,
		grantKey,
		receiptKey,
		witnessKey,
		shutdownKey,
		interruptedKey,
		disableKey,
		takeoverKey,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != checkpoint.Revision ||
		grant != (storedGrant{Attempt: ref, Effect: *state.Cutover.Pending}) ||
		checkpoint.Record.StageID != stageID(view.Work.Task.Task, change.FenceOriginal) ||
		checkpoint.Record.Evidence != evidence(
			rows[0].Value,
			state.Cutover.Plan,
		) || rows[1] != nil || rows[2] != nil || rows[4] != nil {
		return zero, conflict("Managed PostgreSQL fence readback lost its original grant")
	}
	if rows[3] == nil && rows[5] == nil && rows[6] == nil {
		return zero, nil
	}
	authority, reference, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	inputs, inputGuards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	original, err := executionplan.OpenManagedPostgresPredecessor(state.Plan, authority, inputs.PriorRuntime)
	if err != nil {
		return zero, err
	}
	if state.Plan.Operation == change.ReplaceWithDatabase &&
		(inputs.ReplacementCatalog == nil || inputs.ReplacementCatalog.Storage != original.PrimaryStorage) {
		return zero, conflict("Managed PostgreSQL fence readback differs from the reviewed logical restore storage")
	}
	actions, err := repository.readPostgresFenceActions(
		ctx,
		ref,
		revision,
		checkpoint.Revision,
		original.Primary,
		original.PrimaryStorage,
	)
	if err != nil {
		return zero, err
	}
	window, takeover, err := openManagedPostgresFenceShutdown(
		attempt,
		ref,
		checkpoint.Record.RecordedAt,
		original.Primary,
		actions,
		rows[6],
		takeoverKey,
		revision,
	)
	if err != nil {
		return zero, conflict("Managed PostgreSQL fence readback requires the exact timed shutdown admission")
	}
	candidate, verified, err := repository.readSealedManagedPostgresVerifiedCandidate(ctx, ref, revision, loaded)
	if err != nil || verified.ReplayRevision >= checkpoint.Revision {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards := append(
		loaded.guards(ref),
		executor,
		authorityGuard,
		keyvalue.Condition{Key: grantKey, ModRevision: checkpoint.Revision},
		keyvalue.Condition{
			Key: receiptKey,
		},
		keyvalue.Condition{Key: witnessKey},
		keyvalue.Condition{Key: interruptedKey},
		keyvalue.Condition{Key: takeoverKey, ModRevision: rollbackOptionalRevision(rows[6])},
	)
	guards, err = JoinPostgresCredentialReadConditions(
		guards,
		inputGuards,
		actions.Conditions,
		verified.Change.Conditions,
		claims,
	)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	keep = true
	return InterruptedManagedPostgresFence{
		Forward:           attempt,
		Plan:              state.Plan,
		Cutover:           state.Cutover,
		Authority:         authority,
		AuthorityInput:    reference,
		Original:          original,
		GrantRevision:     checkpoint.Revision,
		DisableRevision:   actions.DisabledRevision,
		DisableAt:         actions.DisabledAt,
		ShutdownRevision:  actions.ShutdownRevision,
		ShutdownAt:        actions.ShutdownAt,
		ShutdownExpiresAt: window,
		Candidate:         candidate.Observed,
		Inputs:            inputs,
		Conditions:        guards,
		shutdownTakeover:  takeover,
	}, nil
}

type InterruptedManagedPostgresFenceReadback struct {
	ShutdownRevision  int64                              `json:"shutdown_revision"`
	ShutdownAt        time.Time                          `json:"shutdown_at"`
	ShutdownExpiresAt time.Time                          `json:"shutdown_expires_at"`
	Request           PostgresFenceReceiptRequest        `json:"request"`
	Route             backingendpoint.ManagedObservation `json:"route"`
	ConfigSHA256      string                             `json:"config_sha256"`
}

type storedInterruptedManagedPostgresFence struct {
	Attempt     AttemptRef                              `json:"attempt"`
	Replacement workexecution.Identity                  `json:"replacement"`
	Readback    InterruptedManagedPostgresFenceReadback `json:"readback"`
}

func interruptedManagedPostgresFenceKey(workID string) string {
	return StateKey(workID) + "/postgres-fence/replacement-readback"
}

// PrepareInterruptedManagedPostgresFenceReceipt publishes a normal native
// fence receipt after replacement readback. The caller must commit it with the
// authenticated replacement's session comparisons.
func (repository *Repository) PrepareInterruptedManagedPostgresFenceReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	readback InterruptedManagedPostgresFenceReadback,
	at time.Time,
) (PreparedPostgresFenceReceipt, error) {
	var zero PreparedPostgresFenceReceipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if len(loaded.state.Cutover.Receipts) >= 2 {
		return repository.replayInterruptedManagedPostgresFence(ctx, ref, loaded, replacement, readback)
	}
	scope, err := repository.readInterruptedManagedPostgresFence(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	if !validInterruptedManagedPostgresFenceReadback(scope, readback, at) {
		return zero, conflict(
			"Managed PostgreSQL fence readback differs from the original admitted shutdown and endpoint",
		)
	}
	record := storedPostgresFenceReceipt{Attempt: ref, Request: readback.Request,
		DisabledRevision: scope.DisableRevision, ShutdownRevision: scope.ShutdownRevision}
	raw, err := encode(postgresFenceReceiptKind, record)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	effect := *scope.Cutover.Pending
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: evidence(raw, effect.Plan)}
	loaded.state.Cutover, err = scope.Cutover.Acknowledge(scope.Plan, receipt)
	if err != nil {
		return zero, err
	}
	native, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: scope.GrantRevision}},
	)
	if err != nil {
		return zero, err
	}
	defer clear(native)
	transition, err := loaded.prepareTransition(
		effect,
		ReceiptKey(ref.WorkID, effect.Sequence),
		native,
		2*effect.Sequence,
		at,
		scope.Conditions,
	)
	if err != nil {
		return zero, err
	}
	replacementEvidence, err := encode(interruptedManagedPostgresFenceKind,
		storedInterruptedManagedPostgresFence{Attempt: ref, Replacement: replacement, Readback: readback})
	if err != nil {
		keyvalue.ClearMutationValues(transition.Mutations)
		return zero, err
	}
	transition.Mutations = append(
		transition.Mutations,
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   postgresFenceReceiptKey(ref.WorkID),
			Value: append([]byte(nil), raw...),
		},
	)
	transition.Mutations = append(transition.Mutations, keyvalue.Mutation{Type: keyvalue.MutationPut,
		Key: interruptedManagedPostgresFenceKey(ref.WorkID), Value: replacementEvidence})
	return PreparedPostgresFenceReceipt{PreparedReceipt: PreparedReceipt{Change: transition}, Receipt: receipt}, nil
}

func (repository *Repository) replayInterruptedManagedPostgresFence(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	replacement workexecution.Identity,
	readback InterruptedManagedPostgresFenceReadback,
) (PreparedPostgresFenceReceipt, error) {
	var zero PreparedPostgresFenceReceipt
	if loaded.state.Plan.Mode != change.Managed || !loaded.state.Plan.Operation.ReplacesFromRecoveryPoint() ||
		loaded.view.Work.Task.Task.Action != workexecution.ActionRestore || readback.Request.Present == nil {
		return zero, conflict("Managed PostgreSQL fence replay requires the exact original restore")
	}
	executor, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	revision := loaded.view.Work.ReadRevision
	receipt := loaded.state.Cutover.Receipts[1]
	saved, recorded, guards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](
		ctx,
		repository,
		ref,
		revision,
		receipt,
		postgresFenceReceiptKey(ref.WorkID),
		postgresFenceReceiptKind,
	)
	if err != nil || receipt.Effect.Step != change.FenceOriginal || saved.Attempt != ref ||
		saved.ShutdownRevision != readback.ShutdownRevision || saved.Request.Present == nil ||
		saved.Request.GrantRevision != readback.Request.GrantRevision || *saved.Request.Present != *readback.Request.Present ||
		!saved.Request.ObservedAt.Equal(readback.Request.ObservedAt) {
		return zero, conflict("Managed PostgreSQL fence replay differs from the original committed receipt")
	}
	key := interruptedManagedPostgresFenceKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	proof, err := decode[storedInterruptedManagedPostgresFence](
		interruptedManagedPostgresFenceKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != recorded || proof.Attempt != ref ||
		proof.Replacement != replacement ||
		proof.Readback.ShutdownRevision != readback.ShutdownRevision ||
		!proof.Readback.ShutdownAt.Equal(readback.ShutdownAt) ||
		!proof.Readback.ShutdownExpiresAt.Equal(readback.ShutdownExpiresAt) ||
		proof.Readback.Route != readback.Route ||
		proof.Readback.ConfigSHA256 != readback.ConfigSHA256 ||
		proof.Readback.Request.Present == nil ||
		*proof.Readback.Request.Present != *readback.Request.Present ||
		proof.Readback.Request.GrantRevision != readback.Request.GrantRevision ||
		!proof.Readback.Request.ObservedAt.Equal(readback.Request.ObservedAt) ||
		proof.Readback.Request.Absence != nil ||
		readback.Request.Absence != nil {
		return zero, conflict("Managed PostgreSQL fence replay differs from the admitted replacement readback")
	}
	guards = append(
		append(loaded.guards(ref), executor, keyvalue.Condition{Key: key, ModRevision: recorded}),
		guards...)
	return PreparedPostgresFenceReceipt{Receipt: receipt, PreparedReceipt: PreparedReceipt{
		Change: workqueue.Change{Conditions: guards}, ReplayRevision: recorded,
	}}, nil
}

func validInterruptedManagedPostgresFenceReadback(
	scope InterruptedManagedPostgresFence,
	readback InterruptedManagedPostgresFenceReadback,
	at time.Time,
) bool {
	request := readback.Request
	if scope.ShutdownRevision <= scope.GrantRevision || request.GrantRevision != scope.GrantRevision ||
		readback.ShutdownRevision != scope.ShutdownRevision || request.Present == nil || request.Absence != nil ||
		request.Present.Storage != scope.Original.PrimaryStorage || scope.ShutdownAt.IsZero() || !scope.ShutdownAt.Equal(readback.ShutdownAt) ||
		scope.ShutdownExpiresAt.IsZero() || !scope.ShutdownExpiresAt.Equal(readback.ShutdownExpiresAt) ||
		!recordcodec.IsCanonicalUTC(at) || !recordcodec.IsCanonicalUTC(request.ObservedAt) ||
		request.ObservedAt.After(at) || at.Sub(request.ObservedAt) > 30*time.Second ||
		request.Present.FinishedAt.Before(
			scope.ShutdownAt,
		) || !request.Present.FinishedAt.Before(scope.ShutdownExpiresAt) ||
		!readback.Route.Converged(
			scope.Original.Route.Generation,
		) || readback.ConfigSHA256 != scope.Original.ConfigSHA256 {
		return false
	}
	actions := postgresFenceActions{DisabledRevision: scope.DisableRevision, ShutdownRevision: scope.ShutdownRevision}
	return validatePostgresFencePresent(
		request,
		scope.Original.Primary,
		scope.Candidate,
		actions,
		scope.ShutdownAt,
	) == nil
}

func managedPostgresFenceShutdownWindow(
	actions postgresFenceActions,
	target change.FenceTarget,
	grantedAt, deadline time.Time,
) bool {
	if actions.ShutdownAt.IsZero() || !actions.ShutdownAt.Before(deadline) ||
		!actions.validAdmissionWindow(grantedAt, deadline) {
		return false
	}
	if postgresRestartOriginallyDisabled(target) {
		return actions.DisabledRevision == 0
	}
	return actions.DisabledRevision > 0 && !actions.DisabledAt.IsZero()
}
