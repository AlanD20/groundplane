package publicingress

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	stateKind   = "public-ingress"
	claimKind   = "public-ingress-hostname-claim"
	claimPrefix = "/v1/public-ingress/hostnames/"
)

type Store interface {
	Get(context.Context, string) (*keyvalue.GetResult, error)
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	Transact(context.Context, []keyvalue.Condition, []keyvalue.Mutation) (keyvalue.TransactionResult, error)
}

type Repository struct{ store Store }

func NewRepository(store Store) *Repository { return &Repository{store: store} }

func (repository *Repository) CheckForwardGuards(ctx context.Context, guards []keyvalue.Condition) error {
	return keyvalue.CheckExactConditions(ctx, repository.store, guards, 0)
}

func Key(hostID string) string        { return "/v1/public-ingress/hosts/" + hostID }
func claimKey(hostname string) string { return claimPrefix + hostname }

func (repository *Repository) Read(ctx context.Context, hostID string) (State, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return State{}, err
	}
	if err := recordcodec.ValidateID(ids.KindHost, hostID); err != nil {
		return State{}, err
	}
	key := Key(hostID)
	result, err := repository.store.Get(ctx, key)
	if err != nil {
		return State{}, err
	}
	if result == nil || result.ReadRevision <= 0 {
		return State{}, recordcodec.CorruptRecord()
	}
	return readState(hostID, result.Entry, result.ReadRevision)
}

func (repository *Repository) ReadAt(ctx context.Context, hostID string, revision int64) (State, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return State{}, err
	}
	if err := recordcodec.ValidateID(ids.KindHost, hostID); err != nil {
		return State{}, err
	}
	if revision <= 0 {
		return State{}, errs.New(errs.KindValidationFailed, "ingress snapshot requires a fixed revision")
	}
	result, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{Key(hostID)}, Revision: revision},
	)
	if err != nil {
		return State{}, err
	}
	if result == nil || result.ReadRevision != revision || len(result.Values) != 1 {
		return State{}, recordcodec.CorruptRecord()
	}
	return readState(hostID, result.Values[0], revision)
}

func readState(hostID string, entry *keyvalue.KeyValue, revision int64) (State, error) {
	if entry == nil {
		return State{HostID: hostID}, nil
	}
	defer clear(entry.Value)
	state, err := recordcodec.Decode[State](entry.Value, stateKind)
	if err != nil || state.HostID != hostID || entry.Key != Key(hostID) ||
		entry.ModRevision <= 0 || entry.ModRevision > revision || !state.valid() {
		return State{}, recordcodec.CorruptRecord()
	}
	state.Revision = entry.ModRevision
	return state, nil
}

// Replace publishes durable ingress state and its global hostname claims with
// the same revision fence. Pending and applied ownership coexist until an
// exact activation settles, so a failed candidate cannot release live claims.
func (repository *Repository) Replace(
	ctx context.Context,
	before, after State,
	guards []keyvalue.Condition,
) (State, error) {
	change, err := repository.PrepareReplace(ctx, before, after, guards)
	if err != nil {
		return State{}, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := repository.store.Transact(ctx, change.Conditions, change.Mutations)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return State{}, err
	}
	if !result.Succeeded {
		return State{}, errs.New(errs.KindStateConflict, "public ingress changed while the plan was being reviewed")
	}
	if result.Revision <= before.Revision {
		return State{}, recordcodec.CorruptRecord()
	}
	after, _ = replaceActivePrivateEdge(before, after)
	after.Revision = result.Revision
	return after, nil
}

// PrepareReplace joins the claim and publication fences to accepted Tasks.
// The caller owns the returned mutation bytes.
func (repository *Repository) PrepareReplace(
	ctx context.Context,
	before, after State,
	guards []keyvalue.Condition,
) (workqueue.Change, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return workqueue.Change{}, err
	}
	next, edgeOK := replaceActivePrivateEdge(before, after)
	if before.HostID != after.HostID || before.Revision != after.Revision || !before.valid() || !edgeOK ||
		!next.valid() {
		return workqueue.Change{}, errs.New(errs.KindValidationFailed, "public ingress state transition is invalid")
	}
	after = next
	if before.GitStagedRestoration != nil || after.GitStagedRestoration != nil {
		return workqueue.Change{}, gitRefreshConflict()
	}
	if before.Move != nil && (after.Move == nil || *before.Move != *after.Move) {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"public ingress must retain its Service move reservation",
		)
	}
	if before.Move == nil && after.Move != nil && (before.Pending != nil || !after.Move.MatchesSource(before)) {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Service move source ingress has changed")
	}
	if before.GitRefresh == nil && after.GitRefresh != nil || before.GitRefresh != nil &&
		(after.GitRefresh == nil || !before.GitRefresh.Equal(*after.GitRefresh) ||
			!before.GitRefresh.allowsTransition(before, after)) {
		return workqueue.Change{}, gitRefreshConflict()
	}
	if before.GitRefresh != nil {
		// The held transition preserves the exact presentation and hostname set.
		// Other owners can change a claim only with its current owning Host state.
		return prepareIngressStateChange(before, after, guards, nil, nil)
	}
	return repository.prepareReplace(ctx, before, after, guards)
}

func (repository *Repository) prepareReplace(ctx context.Context, before, after State,
	guards []keyvalue.Condition,
) (workqueue.Change, error) {
	conditions, mutations, err := repository.claimChanges(ctx, before, after)
	if err != nil {
		return workqueue.Change{}, err
	}
	guards, err = reconcileClaimGeneration(conditions, guards)
	if err != nil {
		keyvalue.ClearMutationValues(mutations)
		return workqueue.Change{}, err
	}
	return prepareIngressStateChange(before, after, guards, conditions, mutations)
}

func reconcileClaimGeneration(
	claimConditions, guards []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	var current *keyvalue.Condition
	for index := range claimConditions {
		if claimConditions[index].Key == claimGenerationKey {
			current = &claimConditions[index]
			break
		}
	}
	result := make([]keyvalue.Condition, 0, len(guards))
	var captured *keyvalue.Condition
	for index := range guards {
		guard := guards[index]
		if guard.Key != claimGenerationKey {
			result = append(result, guard)
			continue
		}
		if captured != nil && *captured != guard {
			return nil, errs.New(errs.KindStateConflict, "public hostname authority changed during capture")
		}
		copy := guard
		captured = &copy
	}
	if captured == nil {
		return guards, nil
	}
	if current != nil {
		if *current != *captured {
			return nil, errs.New(errs.KindStateConflict, "public hostname authority changed during capture")
		}
		return result, nil
	}
	return append(result, *captured), nil
}

func prepareIngressStateChange(before, after State, guards, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (workqueue.Change, error) {
	value, err := recordcodec.Encode(stateKind, after)
	if err != nil {
		keyvalue.ClearMutationValues(mutations)
		return workqueue.Change{}, err
	}
	key := Key(before.HostID)
	conditions = append(conditions, keyvalue.Condition{Key: key, ModRevision: before.Revision})
	conditions = append(conditions, guards...)
	mutations = append(mutations, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value})
	return workqueue.Change{Conditions: conditions, Mutations: mutations}, nil
}

type owner struct {
	HostID        string `json:"host_id"`
	EnvironmentID string `json:"environment_id"`
}

func (repository *Repository) claimChanges(
	ctx context.Context,
	before, after State,
) ([]keyvalue.Condition, []keyvalue.Mutation, error) {
	current, err := ownedHosts(before)
	if err != nil {
		return nil, nil, err
	}
	proposed, err := ownedHosts(after)
	if err != nil {
		return nil, nil, err
	}
	currentRouters, valid := routerComponents(before)
	if !valid {
		return nil, nil, recordcodec.CorruptRecord()
	}
	proposedRouters, valid := routerComponents(after)
	if !valid {
		return nil, nil, errs.New(errs.KindValidationFailed, "public ingress router transition is invalid")
	}
	keySet := make(map[string]bool, len(current)+len(proposed))
	for key := range current {
		keySet[key] = true
	}
	for key := range proposed {
		keySet[key] = true
	}
	routerKeys := make(map[string]string)
	executionKeys := make(map[string]bool)
	for environmentID := range currentRouters {
		if currentRouters[environmentID] != proposedRouters[environmentID] {
			key := EnvironmentRouterClaimKey(environmentID)
			keySet[key], routerKeys[key] = true, environmentID
		}
	}
	for environmentID, componentID := range proposedRouters {
		currentComponentID, exists := currentRouters[environmentID]
		if exists && currentComponentID == componentID {
			continue
		}
		key := EnvironmentRouterClaimKey(environmentID)
		keySet[key], routerKeys[key] = true, environmentID
		if !exists {
			claim := workexecution.Claim{ScopeID: environmentID}
			for _, executionKey := range []string{
				workqueue.ClaimKey(claim),
				workqueue.TaskReservationKey(claim),
			} {
				keySet[executionKey], executionKeys[executionKey] = true, true
			}
		}
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if len(keys) == 0 {
		return nil, nil, nil
	}
	result, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys})
	if err != nil {
		return nil, nil, err
	}
	if result == nil {
		return nil, nil, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(result.Values)
	if len(result.Values) != len(keys) || result.ReadRevision <= 0 {
		return nil, nil, recordcodec.CorruptRecord()
	}
	conditions := make([]keyvalue.Condition, 0, len(keys))
	mutations := make([]keyvalue.Mutation, 0, len(keys))
	hostnameChanged := false
	for index, key := range keys {
		entry := result.Values[index]
		if executionKeys[key] {
			if entry != nil {
				keyvalue.ClearMutationValues(mutations)
				return nil, nil, errs.New(
					errs.KindResourceInUse,
					"an Environment routing operation is already in progress",
				)
			}
			conditions = append(conditions, keyvalue.Condition{Key: key})
			continue
		}
		if environmentID, isRouter := routerKeys[key]; isRouter {
			condition, mutation, err := environmentRouterChange(
				key,
				entry,
				result.ReadRevision,
				before.HostID,
				environmentID,
				currentRouters[environmentID],
				proposedRouters[environmentID],
			)
			if err != nil {
				keyvalue.ClearMutationValues(mutations)
				return nil, nil, err
			}
			conditions = append(conditions, condition)
			mutations = append(mutations, mutation)
			continue
		}
		previous, previouslyOwned := current[key]
		next, willOwn := proposed[key]
		revision, err := checkOwner(key, entry, previous, previouslyOwned, result.ReadRevision)
		if err != nil {
			keyvalue.ClearMutationValues(mutations)
			return nil, nil, err
		}
		conditions = append(conditions, keyvalue.Condition{Key: key, ModRevision: revision})
		switch {
		case !willOwn:
			mutations = append(mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
			hostnameChanged = true
		case !previouslyOwned:
			value, err := recordcodec.Encode(claimKind, next)
			if err != nil {
				keyvalue.ClearMutationValues(mutations)
				return nil, nil, err
			}
			mutations = append(mutations, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value})
			hostnameChanged = true
		case next != previous:
			keyvalue.ClearMutationValues(mutations)
			return nil, nil, errs.New(
				errs.KindStateConflict,
				"public ingress hostname requires explicit withdrawal before changing ownership",
			)
		}
	}
	if hostnameChanged {
		condition, err := readClaimGeneration(ctx, repository.store, result.ReadRevision)
		if err != nil {
			keyvalue.ClearMutationValues(mutations)
			return nil, nil, err
		}
		mutation, err := claimGenerationMutation()
		if err != nil {
			keyvalue.ClearMutationValues(mutations)
			return nil, nil, err
		}
		conditions = append(conditions, condition)
		mutations = append(mutations, mutation)
	}
	return conditions, mutations, nil
}

func ownedHosts(state State) (map[string]owner, error) {
	claims := make(map[string]owner)
	for _, publication := range []*Publication{state.Applied, state.Pending} {
		if publication == nil {
			continue
		}
		for _, claim := range publication.Claims {
			key := claimKey(claim.Hostname)
			wanted := owner{HostID: state.HostID, EnvironmentID: claim.EnvironmentID}
			if existing, exists := claims[key]; exists && existing != wanted {
				return nil, errs.New(
					errs.KindStateConflict,
					"public ingress hostname requires explicit withdrawal before changing ownership",
				)
			}
			claims[key] = wanted
		}
	}
	return claims, nil
}

func environmentRouterChange(
	key string,
	value *keyvalue.KeyValue,
	revision int64,
	hostID, environmentID, beforeComponentID, afterComponentID string,
) (keyvalue.Condition, keyvalue.Mutation, error) {
	condition := keyvalue.Condition{Key: key}
	claim := EnvironmentRouterClaim{EnvironmentID: environmentID}
	if value != nil {
		decoded, err := recordcodec.Decode[EnvironmentRouterClaim](value.Value, environmentRouterClaimKind)
		if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision ||
			decoded.EnvironmentID != environmentID || !decoded.valid() {
			return keyvalue.Condition{}, keyvalue.Mutation{}, recordcodec.CorruptRecord()
		}
		claim = decoded
		condition.ModRevision = value.ModRevision
	}
	index, hostClaimed := slices.BinarySearch(claim.HostIDs, hostID)
	if hostClaimed != (beforeComponentID != "") ||
		beforeComponentID != "" && claim.RouterComponentID != beforeComponentID {
		return keyvalue.Condition{}, keyvalue.Mutation{}, recordcodec.CorruptRecord()
	}
	if beforeComponentID != "" && afterComponentID != "" && beforeComponentID != afterComponentID {
		return keyvalue.Condition{}, keyvalue.Mutation{}, errs.New(
			errs.KindStateConflict,
			"public ingress requires explicit withdrawal before changing an Environment router",
		)
	}
	next := EnvironmentRouterClaim{
		EnvironmentID: claim.EnvironmentID, RouterComponentID: claim.RouterComponentID,
		HostIDs: slices.Clone(claim.HostIDs),
	}
	if afterComponentID == "" {
		next.HostIDs = append(next.HostIDs[:index], next.HostIDs[index+1:]...)
		if len(next.HostIDs) == 0 {
			return condition, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key}, nil
		}
	} else {
		if claim.RouterComponentID != "" && claim.RouterComponentID != afterComponentID {
			return keyvalue.Condition{}, keyvalue.Mutation{}, errs.New(
				errs.KindStateConflict,
				"public ingress is using another Environment router generation",
			)
		}
		next.RouterComponentID = afterComponentID
		if !hostClaimed {
			next.HostIDs = append(next.HostIDs, hostID)
			slices.Sort(next.HostIDs)
		}
	}
	if !next.valid() {
		return keyvalue.Condition{}, keyvalue.Mutation{}, errs.New(
			errs.KindValidationFailed,
			"public ingress Environment router claim exceeds its bound",
		)
	}
	encoded, err := recordcodec.Encode(environmentRouterClaimKind, next)
	if err != nil {
		return keyvalue.Condition{}, keyvalue.Mutation{}, err
	}
	return condition, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: encoded}, nil
}

func checkOwner(
	key string,
	value *keyvalue.KeyValue,
	previous owner,
	previouslyOwned bool,
	revision int64,
) (int64, error) {
	if value == nil {
		if previouslyOwned {
			return 0, recordcodec.CorruptRecord()
		}
		return 0, nil
	}
	actual, err := decodeHostnameOwner(key, value, revision)
	if err != nil {
		return 0, err
	}
	if !previouslyOwned || actual != previous {
		return 0, errs.New(errs.KindStateConflict, "public ingress hostname is reserved by a different publication")
	}
	return value.ModRevision, nil
}

func decodeHostnameOwner(key string, value *keyvalue.KeyValue, revision int64) (owner, error) {
	actual, err := recordcodec.Decode[owner](value.Value, claimKind)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision ||
		ids.Validate(
			ids.KindHost,
			actual.HostID,
		) != nil || ids.Validate(ids.KindEnvironment, actual.EnvironmentID) != nil {
		return owner{}, recordcodec.CorruptRecord()
	}
	return actual, nil
}
