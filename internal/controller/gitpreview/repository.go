package gitpreview

import (
	"context"
	"encoding/hex"
	"math"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const stateKind = "git-preview-state"
const quotaKind = "git-preview-project-quota"

type repositoryStore interface {
	Get(context.Context, string) (*keyvalue.GetResult, error)
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error)
	Transact(context.Context, []keyvalue.Condition, []keyvalue.Mutation) (keyvalue.TransactionResult, error)
}

type Repository struct{ store repositoryStore }

func NewRepository(store keyvalue.Store) (*Repository, error) {
	if store == nil {
		return nil, errs.New(errs.KindInternal, "PR preview store is required")
	}
	return &Repository{store: store}, nil
}

// Read captures both fences before GitHub is queried. Conflicting observations
// require a fresh Read and a fresh provider lookup, in that order.
func (repository *Repository) Read(ctx context.Context, identity Identity) (Snapshot, error) {
	return repository.ReadAt(ctx, identity, 0)
}

// ReadAt joins the preview authority to an already captured storage revision.
func (repository *Repository) ReadAt(ctx context.Context, identity Identity, revision int64) (Snapshot, error) {
	if !identity.valid() || revision < 0 {
		return Snapshot{}, errs.New(errs.KindValidationFailed, "PR preview identity is invalid")
	}
	snapshot := Snapshot{identity: identity}
	result, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{
		Keys: []string{
			snapshot.stateKey(),
			snapshot.observationKey(),
			snapshot.generationKey(),
			ownedKey(identity),
		},
		Revision: revision,
	})
	if err != nil {
		return Snapshot{}, err
	}
	if result == nil || len(result.Values) != 4 || result.ReadRevision <= 0 ||
		revision > 0 && result.ReadRevision != revision {
		return Snapshot{}, corruptPreview()
	}
	defer keyvalue.ClearValues(result.Values)
	if entry := result.Values[0]; entry != nil {
		state, err := recordcodec.Decode[State](entry.Value, stateKind)
		if err != nil || entry.Key != snapshot.stateKey() || entry.ModRevision <= 0 ||
			state.Identity != identity || !state.valid() {
			return Snapshot{}, corruptPreview()
		}
		snapshot.state, snapshot.stateRevision = state, entry.ModRevision
	}
	if entry := result.Values[1]; entry != nil {
		if entry.Key != snapshot.observationKey() || entry.ModRevision <= 0 || !slices.Equal(entry.Value, []byte{1}) {
			return Snapshot{}, corruptPreview()
		}
		snapshot.observationRevision = entry.ModRevision
	} else if snapshot.stateRevision != 0 {
		return Snapshot{}, corruptPreview()
	}
	if entry := result.Values[2]; entry != nil {
		if snapshot.state.Phase != PhaseOpen || entry.Key != snapshot.generationKey() ||
			entry.ModRevision <= 0 || !slices.Equal(entry.Value, []byte{1}) {
			return Snapshot{}, corruptPreview()
		}
		snapshot.generationRevision = entry.ModRevision
	} else if snapshot.state.Phase == PhaseOpen {
		return Snapshot{}, corruptPreview()
	}
	if entry := result.Values[3]; entry != nil {
		tracked, err := decodeOwned(*entry)
		if err != nil || tracked != identity || !owned(snapshot.state) {
			return Snapshot{}, corruptPreview()
		}
		snapshot.ownedRevision = entry.ModRevision
	} else if owned(snapshot.state) {
		return Snapshot{}, corruptPreview()
	}
	return snapshot, nil
}

func (repository *Repository) Observe(
	ctx context.Context,
	basis Snapshot,
	observation Observation,
	admission Admission,
) (Snapshot, error) {
	if !basis.identity.valid() || !observation.matches(basis.identity) {
		return Snapshot{}, errs.New(errs.KindScopeUnauthorized, "PR is outside the permitted repository")
	}
	return repository.observe(ctx, basis, observation, admission)
}

// ConfirmClosed consumes a separate authenticated exact-PR closure check when
// GitHub can no longer supply head repository metadata. It cannot admit a preview.
func (repository *Repository) ConfirmClosed(
	ctx context.Context,
	basis Snapshot,
	admission Admission,
) (Snapshot, error) {
	if basis.stateRevision == 0 {
		return Snapshot{}, stateConflict()
	}
	return repository.observe(ctx, basis, Observation{}, admission)
}

// ObserveExcluded advances the exact observation fence after an authenticated
// closed or policy-ineligible PR read. It cannot admit preview effects.
func (repository *Repository) ObserveExcluded(
	ctx context.Context,
	basis Snapshot,
	admission Admission,
) (Snapshot, error) {
	if !basis.identity.valid() {
		return Snapshot{}, stateConflict()
	}
	return repository.observe(ctx, basis, Observation{}, admission)
}

func (repository *Repository) observe(
	ctx context.Context,
	basis Snapshot,
	observation Observation,
	admission Admission,
) (Snapshot, error) {
	if admission.ConnectionGeneration == 0 || admission.PolicyRevision <= 0 || admission.ProjectLimit <= 0 ||
		admission.ProjectLimit > MaximumProjectLimit || len(admission.Guards) == 0 {
		return Snapshot{}, errs.New(errs.KindValidationFailed, "PR preview requires an authorized Project quota")
	}
	current := basis.state
	if current.ConnectionGeneration > admission.ConnectionGeneration ||
		current.PolicyRevision > admission.PolicyRevision {
		return Snapshot{}, stateConflict()
	}
	next := current
	opening := observation.Open && (basis.stateRevision == 0 || current.Phase == PhaseRetired)
	switch {
	case opening:
		if current.Generation == math.MaxUint64 {
			return Snapshot{}, corruptPreview()
		}
		next = State{
			Identity:             basis.identity,
			ConnectionGeneration: admission.ConnectionGeneration,
			PolicyRevision:       admission.PolicyRevision,
			Generation:           current.Generation + 1,
			HeadRevision:         1,
			HeadSHA:              observation.HeadSHA,
			Phase:                PhaseOpen,
		}
	case current.Phase == PhaseOpen && (!observation.Open || current.ConnectionGeneration != admission.ConnectionGeneration):
		next.Phase, next.CleanupAttempt = PhaseClosing, 1
	case current.Phase == PhaseOpen:
		next.PolicyRevision = admission.PolicyRevision
		if current.HeadSHA != observation.HeadSHA {
			if current.HeadRevision == math.MaxUint64 {
				return Snapshot{}, corruptPreview()
			}
			next.HeadSHA = observation.HeadSHA
			next.HeadRevision++
		}
	}

	guards := append(slices.Clone(admission.Guards), basis.stateCondition())
	var mutations []keyvalue.Mutation
	if opening {
		guard, mutation, err := repository.changeQuota(ctx, next, admission.ProjectLimit, false)
		if err != nil {
			return Snapshot{}, err
		}
		guards = append(guards, guard)
		mutations = append(mutations, mutation)
	}
	return repository.publish(ctx, basis, next, guards, mutations, true)
}

// BindEnvironment records native acceptance for the exact generation. It also
// works while closing so recovery can recover an accepted Create's identity.
func (repository *Repository) BindEnvironment(
	ctx context.Context,
	basis Snapshot,
	environmentID string,
	guards []keyvalue.Condition,
) (Snapshot, error) {
	if len(guards) == 0 || ids.Validate(ids.KindEnvironment, environmentID) != nil {
		return Snapshot{}, errs.New(
			errs.KindValidationFailed,
			"PR preview requires native Environment ownership evidence",
		)
	}
	current := basis.state
	if basis.stateRevision == 0 || (current.Phase != PhaseOpen && current.Phase != PhaseClosing) ||
		(current.EnvironmentID != "" && current.EnvironmentID != environmentID) {
		return Snapshot{}, stateConflict()
	}
	next := current
	next.EnvironmentID = environmentID
	return repository.publishState(ctx, basis, next, guards)
}

// BeginRetirement fences an open generation after Policy disable or App
// revocation. The caller supplies durable proof of that exact revocation.
func (repository *Repository) BeginRetirement(
	ctx context.Context,
	basis Snapshot,
	revocation []keyvalue.Condition,
) (Snapshot, error) {
	if _, err := basis.OpenCondition(basis.state.Generation, basis.state.HeadRevision); err != nil {
		return Snapshot{}, err
	}
	if len(revocation) == 0 {
		return Snapshot{}, errs.New(
			errs.KindValidationFailed,
			"PR preview retirement requires revoked authority evidence",
		)
	}
	next := basis.state
	next.Phase, next.CleanupAttempt = PhaseClosing, 1
	return repository.publishState(ctx, basis, next, revocation)
}

func (repository *Repository) FailCleanup(
	ctx context.Context,
	basis Snapshot,
	proof []keyvalue.Condition,
	taskID string,
) (Snapshot, error) {
	if _, err := basis.CleanupCondition(basis.state.Generation); err != nil {
		return Snapshot{}, err
	}
	if len(proof) == 0 {
		return Snapshot{}, errs.New(errs.KindValidationFailed, "PR preview cleanup failure requires native evidence")
	}
	next := basis.state
	next.Phase = PhaseCleanupFailed
	if taskID != "" {
		if ids.Validate(ids.KindTask, taskID) != nil {
			return Snapshot{}, nativeMismatch()
		}
		for _, guard := range proof {
			if guard.Key == workqueue.TaskKey(taskID) && !guard.Prefix && guard.ModRevision > 0 {
				next.CleanupFailureTaskID, next.CleanupFailureRevision = taskID, guard.ModRevision
				break
			}
		}
		if next.CleanupFailureRevision == 0 {
			return Snapshot{}, nativeMismatch()
		}
	}
	return repository.publishState(ctx, basis, next, proof)
}

func (repository *Repository) retryCleanup(
	ctx context.Context,
	basis Snapshot,
	authority []keyvalue.Condition,
) (Snapshot, error) {
	if basis.stateRevision == 0 || basis.state.Phase != PhaseCleanupFailed {
		return Snapshot{}, stateConflict()
	}
	if len(authority) == 0 {
		return Snapshot{}, errs.New(errs.KindValidationFailed, "PR preview cleanup Retry requires current authority")
	}
	next := basis.state
	if next.CleanupAttempt == math.MaxUint64 {
		return Snapshot{}, corruptPreview()
	}
	next.CleanupAttempt++
	next.Phase = PhaseClosing
	next.CleanupFailureTaskID, next.CleanupFailureRevision = "", 0
	return repository.publishState(ctx, basis, next, authority)
}

// CompleteCleanup releases the quota only with current, proven native teardown.
// Proof must cover withdrawn ingress, removed Environment and retired build
// authority, or durable proof that those effects were never accepted.
func (repository *Repository) CompleteCleanup(ctx context.Context, basis Snapshot, proof []keyvalue.Condition,
	release workqueue.Change,
) (Snapshot, error) {
	condition, err := basis.CleanupCondition(basis.state.Generation)
	if err != nil {
		return Snapshot{}, err
	}
	if len(proof) == 0 {
		return Snapshot{}, errs.New(errs.KindValidationFailed, "PR preview cleanup requires native completion evidence")
	}
	if err := validateLeaseRelease(basis.state, release); err != nil {
		return Snapshot{}, err
	}
	guard, mutation, err := repository.changeQuota(ctx, basis.state, 0, true)
	if err != nil {
		return Snapshot{}, err
	}
	next := basis.state
	next.Phase = PhaseRetired
	change, err := workqueue.JoinChanges(workqueue.Change{
		Conditions: append(slices.Clone(proof), condition, guard),
		Mutations:  []keyvalue.Mutation{mutation},
	}, release)
	if err != nil {
		return Snapshot{}, err
	}
	return repository.publish(ctx, basis, next, change.Conditions, change.Mutations, false)
}

func validateLeaseRelease(state State, release workqueue.Change) error {
	if len(release.Mutations) == 0 && len(release.Conditions) == 0 && state.EnvironmentID == "" {
		return nil
	}
	if len(release.Mutations) != 1 {
		return nativeMismatch()
	}
	write := release.Mutations[0]
	if write.Type != keyvalue.MutationPut || write.Prefix || len(write.Value) == 0 ||
		!slices.ContainsFunc(release.Conditions, func(condition keyvalue.Condition) bool {
			return condition.Key == write.Key && !condition.Prefix && condition.ModRevision > 0
		}) {
		return nativeMismatch()
	}
	return nil
}

func (repository *Repository) publishState(
	ctx context.Context,
	basis Snapshot,
	next State,
	guards []keyvalue.Condition,
) (Snapshot, error) {
	return repository.publish(ctx, basis, next, append(slices.Clone(guards), basis.stateCondition()), nil, false)
}

func (repository *Repository) publish(
	ctx context.Context,
	basis Snapshot,
	next State,
	guards []keyvalue.Condition,
	writes []keyvalue.Mutation,
	observed bool,
) (Snapshot, error) {
	// Even unchanged polls and closed PRs never admitted advance the observation
	// CAS. Keep it separate from the state CAS so repeats do not disrupt native work.
	if observed {
		key := basis.observationKey()
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: basis.observationRevision})
		writes = append(writes, put(key, []byte{1}))
	}
	changed := basis.state != next
	wasOwned, isOwned := owned(basis.state), owned(next)
	if wasOwned != isOwned {
		key := ownedKey(basis.identity)
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: basis.ownedRevision})
		if isOwned {
			value, err := recordcodec.Encode(ownedKind, basis.identity)
			if err != nil {
				return Snapshot{}, err
			}
			writes = append(writes, put(key, value))
		} else {
			writes = append(writes, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
		}
	}
	opened := basis.state.Phase != PhaseOpen && next.Phase == PhaseOpen
	closed := basis.state.Phase == PhaseOpen && next.Phase != PhaseOpen
	if opened || closed {
		key := basis.generationKey()
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: basis.generationRevision})
		if opened {
			writes = append(writes, put(key, []byte{1}))
		} else {
			writes = append(writes, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
		}
	}
	if changed {
		value, err := recordcodec.Encode(stateKind, next)
		if err != nil {
			return Snapshot{}, err
		}
		writes = append(writes, put(basis.stateKey(), value))
	}
	result, err := repository.store.Transact(ctx, guards, writes)
	if err != nil {
		return Snapshot{}, err
	}
	if !result.Succeeded {
		return Snapshot{}, stateConflict()
	}
	if result.Revision <= 0 {
		return Snapshot{}, corruptPreview()
	}
	if changed {
		basis.state, basis.stateRevision = next, result.Revision
	}
	if observed {
		basis.observationRevision = result.Revision
	}
	if opened {
		basis.generationRevision = result.Revision
	} else if closed {
		basis.generationRevision = 0
	}
	if !wasOwned && isOwned {
		basis.ownedRevision = result.Revision
	} else if wasOwned && !isOwned {
		basis.ownedRevision = 0
	}
	return basis, nil
}

func (repository *Repository) changeQuota(
	ctx context.Context,
	state State,
	limit int,
	release bool,
) (keyvalue.Condition, keyvalue.Mutation, error) {
	key := root + "project-quotas/" + state.Identity.ProjectID
	condition := keyvalue.Condition{Key: key}
	read, err := repository.store.Get(ctx, key)
	if err != nil {
		return keyvalue.Condition{}, keyvalue.Mutation{}, err
	}
	if read == nil || read.ReadRevision <= 0 {
		return keyvalue.Condition{}, keyvalue.Mutation{}, corruptPreview()
	}
	claims := make(map[string]uint64)
	if entry := read.Entry; entry != nil {
		claims, err = recordcodec.Decode[map[string]uint64](entry.Value, quotaKind)
		if err != nil || entry.Key != key || entry.ModRevision <= 0 || !validClaims(claims) {
			return keyvalue.Condition{}, keyvalue.Mutation{}, corruptPreview()
		}
		condition.ModRevision = entry.ModRevision
	}
	identity := state.Identity.PreviewID()
	claim, exists := claims[identity]
	if release {
		if !exists || claim != state.Generation {
			return keyvalue.Condition{}, keyvalue.Mutation{}, stateConflict()
		}
		delete(claims, identity)
	} else {
		if exists || len(claims) >= limit {
			return keyvalue.Condition{}, keyvalue.Mutation{}, errs.New(errs.KindResourceInUse, "Project PR preview quota is occupied")
		}
		claims[identity] = state.Generation
	}
	if len(claims) == 0 {
		return condition, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key}, nil
	}
	value, err := recordcodec.Encode(quotaKind, claims)
	return condition, put(key, value), err
}

func validClaims(claims map[string]uint64) bool {
	if len(claims) == 0 || len(claims) > MaximumProjectLimit {
		return false
	}
	for identity, generation := range claims {
		value, err := hex.DecodeString(identity)
		if err != nil || len(value) != 32 || hex.EncodeToString(value) != identity || generation == 0 {
			return false
		}
	}
	return true
}

func corruptPreview() error {
	return errs.New(errs.KindInternal, "PR preview authority record is invalid")
}

func put(key string, value []byte) keyvalue.Mutation {
	return keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value}
}
