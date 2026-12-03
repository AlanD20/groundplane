// Package operatorchatstore owns the persistence namespace for operator chat.
package operatorchatstore

import (
	"context"
	"io/fs"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const prefix = "/v1/operator-chat/"

type Store interface {
	Get(context.Context, string) (*keyvalue.GetResult, error)
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	Transact(context.Context, []keyvalue.Condition, []keyvalue.Mutation) (keyvalue.TransactionResult, error)
}

type Repository struct{ store Store }

func New(store Store) *Repository { return &Repository{store: store} }

func (repository *Repository) Get(ctx context.Context, key string) ([]byte, int64, error) {
	physical, err := namespaced(key)
	if err != nil {
		return nil, 0, err
	}
	found, err := repository.store.Get(ctx, physical)
	if err != nil {
		return nil, 0, err
	}
	if found.Entry == nil {
		return nil, 0, nil
	}
	return found.Entry.Value, found.Entry.ModRevision, nil
}

func (repository *Repository) Apply(
	ctx context.Context,
	checks map[string]int64,
	changes map[string][]byte,
) (bool, error) {
	conditions := make([]keyvalue.Condition, 0, len(checks))
	mutations := make([]keyvalue.Mutation, 0, len(changes))
	for key, revision := range checks {
		physical, err := namespaced(key)
		if err != nil {
			return false, err
		}
		conditions = append(conditions, keyvalue.Condition{Key: physical, ModRevision: revision})
	}
	for key, value := range changes {
		physical, err := namespaced(key)
		if err != nil {
			return false, err
		}
		kind := keyvalue.MutationPut
		if value == nil {
			kind = keyvalue.MutationDelete
		}
		mutations = append(mutations, keyvalue.Mutation{Type: kind, Key: physical, Value: value})
	}
	slices.SortFunc(conditions, func(a, b keyvalue.Condition) int { return strings.Compare(a.Key, b.Key) })
	if len(mutations) == 0 {
		return repository.checkSnapshot(ctx, conditions)
	}
	slices.SortFunc(mutations, func(a, b keyvalue.Mutation) int { return strings.Compare(a.Key, b.Key) })
	result, err := repository.store.Transact(ctx, conditions, mutations)
	keyvalue.ClearValues(result.FailureReads)
	return result.Succeeded, err
}

func (repository *Repository) checkSnapshot(ctx context.Context, conditions []keyvalue.Condition) (bool, error) {
	if len(conditions) == 0 {
		return true, nil
	}
	keys := make([]string, len(conditions))
	for index, condition := range conditions {
		keys[index] = condition.Key
	}
	result, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys})
	if err != nil {
		return false, err
	}
	defer keyvalue.ClearValues(result.Values)
	for index, value := range result.Values {
		if value == nil && conditions[index].ModRevision != 0 ||
			value != nil && value.ModRevision != conditions[index].ModRevision {
			return false, nil
		}
	}
	return true, nil
}

func namespaced(key string) (string, error) {
	if !fs.ValidPath(key) || key == "." || strings.ContainsAny(key, "\\\x00") || len(key) > 256 {
		return "", errs.New(errs.KindInternal, "invalid operator chat storage key")
	}
	return prefix + key, nil
}
