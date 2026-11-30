package publicingress

import (
	"bytes"
	"context"
	"slices"
	"sort"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestTunnelHostnameAuthorityRejectsHostClaimsAndDistinguishesUnknown(t *testing.T) {
	store := newTunnelAuthorityStore()
	hostEnvironment, tunnelEnvironment := ids.New(ids.KindEnvironment), ids.New(ids.KindEnvironment)
	store.seedHostClaim(t, "app.example.test", hostEnvironment)

	exact := []string{"app.example.test"}
	_, err := PrepareTunnelHostnameAuthority(t.Context(), store, tunnelEnvironment,
		TunnelHostnameAuthority{}, TunnelHostnameAuthority{Enabled: true, Hostnames: &exact}, store.revision)
	if kind, _ := errs.KindOf(err); kind != errs.KindResourceInUse {
		t.Fatalf("Host-first exact ownership error = %v", err)
	}
	_, err = PrepareTunnelHostnameAuthority(t.Context(), store, tunnelEnvironment,
		TunnelHostnameAuthority{}, TunnelHostnameAuthority{Enabled: true}, store.revision)
	if kind, _ := errs.KindOf(err); kind != errs.KindResourceInUse {
		t.Fatalf("unknown Tunnel ownership error = %v", err)
	}

	nonoverlap := []string{"other.example.test"}
	change, err := PrepareTunnelHostnameAuthority(t.Context(), store, tunnelEnvironment,
		TunnelHostnameAuthority{}, TunnelHostnameAuthority{Enabled: true, Hostnames: &nonoverlap}, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	if len(change.Conditions) != 1 || change.Conditions[0].Key != claimGenerationKey ||
		len(change.Mutations) != 1 || change.Mutations[0].Key != claimGenerationKey {
		t.Fatalf("exact non-overlapping authority change = %#v", change)
	}

	none := []string{}
	if _, err := PrepareTunnelHostnameAuthority(t.Context(), store, tunnelEnvironment,
		TunnelHostnameAuthority{}, TunnelHostnameAuthority{Enabled: true, Hostnames: &none}, store.revision); err != nil {
		t.Fatalf("explicit empty ownership was treated as unknown: %v", err)
	}
}

func TestTunnelAndHostHostnameWritersFenceStaleCutoversBothWays(t *testing.T) {
	for _, tunnelFirst := range []bool{true, false} {
		name := "Host-first"
		if tunnelFirst {
			name = "Tunnel-first"
		}
		t.Run(name, func(t *testing.T) {
			store := newTunnelAuthorityStore()
			hostEnvironment, tunnelEnvironment := ids.New(ids.KindEnvironment), ids.New(ids.KindEnvironment)
			hostID := ids.New(ids.KindHost)
			hostname := "app.example.test"
			names := []string{hostname}
			tunnel, err := PrepareTunnelHostnameAuthority(t.Context(), store, tunnelEnvironment,
				TunnelHostnameAuthority{}, TunnelHostnameAuthority{Enabled: true, Hostnames: &names}, store.revision)
			if err != nil {
				t.Fatal(err)
			}
			defer keyvalue.ClearMutationValues(tunnel.Mutations)
			repository := NewRepository(store)
			hostConditions, hostMutations, err := repository.claimChanges(t.Context(),
				State{HostID: hostID},
				State{HostID: hostID, Pending: &Publication{Claims: []Claim{{
					Hostname: hostname, EnvironmentID: hostEnvironment,
				}}}},
			)
			if err != nil {
				t.Fatal(err)
			}
			defer keyvalue.ClearMutationValues(hostMutations)

			firstConditions, firstMutations := hostConditions, hostMutations
			secondConditions, secondMutations := tunnel.Conditions, tunnel.Mutations
			if tunnelFirst {
				firstConditions, firstMutations = tunnel.Conditions, tunnel.Mutations
				secondConditions, secondMutations = hostConditions, hostMutations
			}
			first, err := store.Transact(t.Context(), firstConditions, firstMutations)
			if err != nil || !first.Succeeded {
				t.Fatalf("first writer did not commit: result = %#v, err = %v", first, err)
			}
			second, err := store.Transact(t.Context(), secondConditions, secondMutations)
			if err != nil || second.Succeeded {
				t.Fatalf("stale competing writer result = %#v, err = %v", second, err)
			}
		})
	}
}

func TestHostClaimWriteRejectsAStaleTunnelInventoryGuard(t *testing.T) {
	current := keyvalue.Condition{Key: claimGenerationKey, ModRevision: 12}
	captured := keyvalue.Condition{Key: claimGenerationKey, ModRevision: 11}
	if _, err := reconcileClaimGeneration([]keyvalue.Condition{current}, []keyvalue.Condition{captured}); err == nil {
		t.Fatal("accepted a Host claim prepared from an older Tunnel inventory")
	}
	guards, err := reconcileClaimGeneration(
		[]keyvalue.Condition{current},
		[]keyvalue.Condition{current, {Key: "/other", ModRevision: 4}},
	)
	if err != nil || !slices.Equal(guards, []keyvalue.Condition{{Key: "/other", ModRevision: 4}}) {
		t.Fatalf("exact captured generation was not deduplicated: guards = %#v, err = %v", guards, err)
	}
}

type tunnelAuthorityStore struct {
	revision int64
	records  map[string]*keyvalue.KeyValue
}

func newTunnelAuthorityStore() *tunnelAuthorityStore {
	return &tunnelAuthorityStore{revision: 1, records: make(map[string]*keyvalue.KeyValue)}
}

func (store *tunnelAuthorityStore) Get(ctx context.Context, key string) (*keyvalue.GetResult, error) {
	result, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	if err != nil {
		return nil, err
	}
	return &keyvalue.GetResult{Entry: result.Values[0], ReadRevision: result.ReadRevision}, nil
}

func (store *tunnelAuthorityStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if request.Revision != 0 && request.Revision != store.revision {
		return nil, errs.New(errs.KindStateConflict, "test snapshot is stale")
	}
	result := &keyvalue.GetManyResult{
		ReadRevision: store.revision, ResponseRevision: store.revision,
		Values: make([]*keyvalue.KeyValue, len(request.Keys)),
	}
	for index, key := range request.Keys {
		if value := store.records[key]; value != nil {
			copy := *value
			copy.Value = bytes.Clone(value.Value)
			result.Values[index] = &copy
		}
	}
	return result, nil
}

func (store *tunnelAuthorityStore) Range(
	_ context.Context,
	request keyvalue.RangeRequest,
) (*keyvalue.RangeResult, error) {
	if request.Revision != 0 && request.Revision != store.revision {
		return nil, errs.New(errs.KindStateConflict, "test snapshot is stale")
	}
	keys := make([]string, 0, len(store.records))
	for key := range store.records {
		if len(key) >= len(request.Prefix) && key[:len(request.Prefix)] == request.Prefix &&
			key > request.StartExclusive {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	limit := len(keys)
	if request.Limit > 0 && int(request.Limit) < limit {
		limit = int(request.Limit)
	}
	result := &keyvalue.RangeResult{
		ReadRevision: store.revision, ResponseRevision: store.revision, More: limit < len(keys),
		Values: make([]keyvalue.KeyValue, limit),
	}
	for index, key := range keys[:limit] {
		result.Values[index] = *store.records[key]
		result.Values[index].Value = bytes.Clone(result.Values[index].Value)
	}
	return result, nil
}

func (store *tunnelAuthorityStore) Transact(
	_ context.Context,
	conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	for _, condition := range conditions {
		if condition.Prefix || keyvalue.RevisionOf(store.records[condition.Key]) != condition.ModRevision {
			return keyvalue.TransactionResult{Revision: store.revision}, nil
		}
	}
	store.revision++
	for _, mutation := range mutations {
		switch mutation.Type {
		case keyvalue.MutationPut:
			store.records[mutation.Key] = &keyvalue.KeyValue{
				Key: mutation.Key, Value: bytes.Clone(mutation.Value), ModRevision: store.revision,
			}
		case keyvalue.MutationDelete:
			delete(store.records, mutation.Key)
		}
	}
	return keyvalue.TransactionResult{Succeeded: true, Revision: store.revision}, nil
}

func (store *tunnelAuthorityStore) seedHostClaim(t *testing.T, hostname, environmentID string) {
	t.Helper()
	hostID := ids.New(ids.KindHost)
	claim, err := recordcodec.Encode(claimKind, owner{HostID: hostID, EnvironmentID: environmentID})
	if err != nil {
		t.Fatal(err)
	}
	generation, err := claimGenerationMutation()
	if err != nil {
		t.Fatal(err)
	}
	defer clear(generation.Value)
	store.revision++
	store.records[claimKey(hostname)] = &keyvalue.KeyValue{
		Key: claimKey(hostname), Value: claim, ModRevision: store.revision,
	}
	store.records[generation.Key] = &keyvalue.KeyValue{
		Key: generation.Key, Value: slices.Clone(generation.Value), ModRevision: store.revision,
	}
}
