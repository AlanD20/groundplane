package backingchange

import (
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedEndpointContinuationKind = "backing-change-managed-endpoint-continuation"
	managedEndpointContinuationTTL  = 2 * time.Minute
)

type managedEndpointContinuation struct {
	Forward               AttemptRef                                    `json:"forward"`
	Replacement           workexecution.Identity                        `json:"replacement"`
	Effect                change.Effect                                 `json:"effect"`
	Authority             workexecution.Input                           `json:"authority"`
	Candidate             executionplan.StartedBackingPostgresCandidate `json:"candidate"`
	GrantRevision         int64                                         `json:"grant_revision"`
	PriorDispatchRevision int64                                         `json:"prior_dispatch_revision"`
	IssuedAt              time.Time                                     `json:"issued_at"`
	ExpiresAt             time.Time                                     `json:"expires_at"`
}

type PreparedManagedEndpointContinuation struct {
	Change         workqueue.Change
	GrantRevision  int64
	ReplayRevision int64
}

type InterruptedManagedEndpointContinuation struct {
	Revision  int64
	ExpiresAt time.Time
}

func managedEndpointContinuationKey(workID string, generation uint64) string {
	return StateKey(workID) + "/managed-endpoint/continuation/" + strconv.FormatUint(generation, 10)
}

// PrepareInterruptedManagedEndpointGrant advances a replacement from the
// already recorded candidate start to the original reviewed switch. It
// cannot start a candidate and the separate continuation owns dispatch.
func (repository *Repository) PrepareInterruptedManagedEndpointGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedGrant, error) {
	var zero PreparedGrant
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	if !view.ActiveAttempt || view.Work.Task.Task.Stop != nil || view.Work.Item.Item.ForwardRevoked ||
		view.Work.Item.Item.Phase != workexecution.Running || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		plan.Mode != change.Managed || !plan.Operation.ReplacesFromRecoveryPoint() ||
		checkpoint.Record == nil || checkpoint.Record.Sequence != 8 || checkpoint.Revision != loaded.stateRevision ||
		len(cutover.Receipts) != 4 || cutover.Pending != nil || at.Before(checkpoint.Record.RecordedAt) {
		return zero, invalidManagedEndpointSwitch()
	}
	executor, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	inputs, inputGuards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	switchGuards, err := repository.readManagedPostgresSwitchAuthority(ctx, ref, revision, loaded, inputs)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	next, err := cutover.Begin(plan)
	if err != nil || next.Pending == nil || next.Pending.Step != change.SwitchEndpoint || next.Pending.Sequence != 5 {
		return zero, invalidManagedEndpointSwitch()
	}
	effect := *next.Pending
	authority, _, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if prepared, err := managedEndpointEffect(next, authority); err != nil || prepared != effect {
		return zero, invalidManagedEndpointSwitch()
	}
	guards := append(
		loaded.guards(ref),
		executor,
		authorityGuard,
		keyvalue.Condition{Key: managedEndpointDispatchKey(ref.WorkID)},
		keyvalue.Condition{
			Key: managedEndpointReceiptKey(ref.WorkID),
		},
		keyvalue.Condition{Key: ReceiptKey(ref.WorkID, effect.Sequence)},
	)
	guards, err = JoinPostgresCredentialReadConditions(guards, inputGuards, switchGuards, claims)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	raw, err := encode(grantKind, storedGrant{Attempt: ref, Effect: effect})
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	loaded.state.Cutover = next
	prepared, err := loaded.prepareTransition(
		effect,
		GrantKey(ref.WorkID, effect.Sequence),
		raw,
		2*effect.Sequence-1,
		at,
		guards,
	)
	return PreparedGrant{Change: prepared, Effect: effect}, err
}

// PrepareInterruptedManagedEndpointContinuation reserves only the same
// pending switch for the replacement process. If the original process
// never dispatched, its absence is compared and the replacement's first
// dispatch and authorization are committed together.
func (repository *Repository) PrepareInterruptedManagedEndpointContinuation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedManagedEndpointContinuation, error) {
	var zero PreparedManagedEndpointContinuation
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	scope, err := repository.readInterruptedManagedEndpointInspection(ctx, ref, loaded, replacement, true)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	at = at.UTC()
	if !recordcodec.IsCanonicalUTC(at) || at.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		at.Before(scope.AdmittedAt) {
		return zero, invalidManagedEndpointSwitch()
	}
	effect := *scope.Cutover.Pending
	key := managedEndpointContinuationKey(ref.WorkID, replacement.Generation)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: key}
	if rows[0] != nil {
		saved, err := openManagedEndpointContinuation(
			rows[0],
			key,
			revision,
			ref,
			replacement,
			effect,
			scope.AuthorityInput,
			scope.Candidate,
			scope.GrantRevision,
			scope.DispatchRevision,
			scope.AdmittedAt,
		)
		if err != nil || at.Before(saved.IssuedAt) {
			return zero, invalidManagedEndpointSwitch()
		}
		guard.ModRevision = rows[0].ModRevision
		if at.Before(saved.ExpiresAt) {
			return PreparedManagedEndpointContinuation{
				Change:         workqueue.Change{Conditions: append(scope.Conditions, guard)},
				GrantRevision:  scope.GrantRevision,
				ReplayRevision: guard.ModRevision,
			}, nil
		}
	}
	record := managedEndpointContinuation{
		Forward:               ref,
		Replacement:           replacement,
		Effect:                effect,
		Authority:             scope.AuthorityInput,
		Candidate:             scope.Candidate,
		GrantRevision:         scope.GrantRevision,
		PriorDispatchRevision: scope.DispatchRevision,
		IssuedAt:              at,
		ExpiresAt:             at.Add(managedEndpointContinuationTTL),
	}
	raw, err := encode(managedEndpointContinuationKind, record)
	if err != nil {
		return zero, err
	}
	mutations := []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	if scope.DispatchRevision == 0 {
		dispatch, err := encode(
			managedEndpointDispatchKind,
			storedManagedEndpointDispatch{Attempt: ref, GrantRevision: scope.GrantRevision,
				Effect: effect, Authority: scope.AuthorityInput, AdmittedAt: at, Replacement: replacement},
		)
		if err != nil {
			clear(raw)
			return zero, err
		}
		mutations = append(
			mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: managedEndpointDispatchKey(ref.WorkID), Value: dispatch},
		)
	}
	return PreparedManagedEndpointContinuation{
		Change:        workqueue.Change{Conditions: append(scope.Conditions, guard), Mutations: mutations},
		GrantRevision: scope.GrantRevision,
	}, nil
}

func openManagedEndpointContinuation(
	row *keyvalue.KeyValue,
	key string,
	revision int64,
	ref AttemptRef,
	replacement workexecution.Identity,
	effect change.Effect,
	authority workexecution.Input,
	candidate executionplan.StartedBackingPostgresCandidate,
	grantRevision, dispatchRevision int64,
	admittedAt time.Time,
) (managedEndpointContinuation, error) {
	saved, err := decode[managedEndpointContinuation](managedEndpointContinuationKind, row, key, revision)
	if err != nil || dispatchRevision <= grantRevision || row.ModRevision < dispatchRevision ||
		saved.Forward != ref || saved.Replacement != replacement || saved.Effect != effect || saved.Authority != authority ||
		saved.Candidate != candidate || saved.GrantRevision != grantRevision ||
		!recordcodec.IsCanonicalUTC(saved.IssuedAt) || saved.IssuedAt.Before(admittedAt) ||
		!recordcodec.IsCanonicalUTC(
			saved.ExpiresAt,
		) || saved.ExpiresAt.Sub(saved.IssuedAt) != managedEndpointContinuationTTL {
		return managedEndpointContinuation{}, invalidManagedEndpointSwitch()
	}
	if saved.PriorDispatchRevision == 0 {
		if row.ModRevision != dispatchRevision || !saved.IssuedAt.Equal(admittedAt) {
			return managedEndpointContinuation{}, invalidManagedEndpointSwitch()
		}
	} else if saved.PriorDispatchRevision != dispatchRevision || row.ModRevision <= dispatchRevision {
		return managedEndpointContinuation{}, invalidManagedEndpointSwitch()
	}
	return saved, nil
}

// ReadInterruptedManagedEndpointContinuation reopens the route and its lease
// at the commit revision before delivering the replacement's authority.
func (repository *Repository) ReadInterruptedManagedEndpointContinuation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	continuationRevision int64,
	at time.Time,
) (InterruptedManagedEndpointInspection, InterruptedManagedEndpointContinuation, error) {
	var zero InterruptedManagedEndpointInspection
	var noContinuation InterruptedManagedEndpointContinuation
	scope, err := repository.ReadInterruptedManagedEndpointInspection(ctx, ref, revision, replacement)
	if err != nil {
		return zero, noContinuation, err
	}
	key := managedEndpointContinuationKey(ref.WorkID, replacement.Generation)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		clearInterruptedPostgresServingInputs(scope.Inputs)
		return zero, noContinuation, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := openManagedEndpointContinuation(rows[0], key, revision, ref, replacement, *scope.Cutover.Pending,
		scope.AuthorityInput, scope.Candidate, scope.GrantRevision, scope.DispatchRevision, scope.AdmittedAt)
	if err != nil || rows[0].ModRevision != continuationRevision || at.Before(saved.IssuedAt) ||
		!at.Before(saved.ExpiresAt) {
		clearInterruptedPostgresServingInputs(scope.Inputs)
		return zero, noContinuation, invalidManagedEndpointSwitch()
	}
	scope.Conditions = append(scope.Conditions, keyvalue.Condition{Key: key, ModRevision: continuationRevision})
	return scope, InterruptedManagedEndpointContinuation{
		Revision:  continuationRevision,
		ExpiresAt: saved.ExpiresAt,
	}, nil
}

func (repository *Repository) readManagedEndpointContinuationReportGuard(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	candidate executionplan.StartedBackingPostgresCandidate,
	admittedAt time.Time,
	effect change.Effect,
	continuation InterruptedManagedEndpointContinuation,
	report change.ManagedEndpointSwitchReport,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	if continuation == (InterruptedManagedEndpointContinuation{}) {
		return zero, nil
	}
	key := managedEndpointContinuationKey(ref.WorkID, replacement.Generation)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := openManagedEndpointContinuation(rows[0], key, revision, ref, replacement, effect, report.Authority,
		candidate, report.GrantRevision, report.DispatchRevision, admittedAt)
	if err != nil || rows[0].ModRevision != continuation.Revision || !saved.ExpiresAt.Equal(continuation.ExpiresAt) ||
		report.ObservedAt.Before(saved.IssuedAt) || !report.ObservedAt.Before(saved.ExpiresAt) {
		return zero, invalidManagedEndpointSwitch()
	}
	return keyvalue.Condition{Key: key, ModRevision: continuation.Revision}, nil
}
