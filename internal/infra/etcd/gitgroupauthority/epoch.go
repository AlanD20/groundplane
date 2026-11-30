// Package gitgroupauthority scopes version fences for staged Git Group admission.
package gitgroupauthority

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const prefix = "/v1/runtime/git-group-authority/"
const marker = "v1"

// Scope selects an independent monotonic revision marker. Owners derive it
// from the authenticated durable record that their transaction changes.
type Scope struct {
	name string
	id   string
	kind ids.Kind
}

func Environment(envID string) Scope {
	return Scope{name: "environment", id: envID, kind: ids.KindEnvironment}
}

func Tenant(tenantID string) Scope { return Scope{name: "tenant", id: tenantID, kind: ids.KindTenant} }

func (scope Scope) Key() string { return prefix + scope.name + "/" + scope.id }

// AppendMutations rewrites each requested marker once. Call it on the final
// owner mutation list, in the same CAS as the authority change. The etcd
// ModRevision is the epoch. Standalone marker writes confer no authority.
func AppendMutations(mutations []keyvalue.Mutation, scopes ...Scope) ([]keyvalue.Mutation, error) {
	keys, err := scopeKeys(scopes)
	if err != nil {
		return nil, err
	}
	for _, key := range keys {
		present := false
		for _, change := range mutations {
			if change.Prefix && strings.HasPrefix(key, change.Key) {
				return nil, conflict("Git Group authority marker overlaps a prefix write")
			}
			if change.Key != key {
				continue
			}
			if present || change.Type != keyvalue.MutationPut || string(change.Value) != marker {
				return nil, conflict("Git Group authority marker has a conflicting write")
			}
			present = true
		}
		if !present {
			mutations = append(
				mutations,
				keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: []byte(marker)},
			)
		}
	}
	return mutations, nil
}

// SameMarkerPut recognizes the only duplicate writes a transaction may fold.
// Both owners intend the same epoch advance at the enclosing CAS revision.
func SameMarkerPut(left, right keyvalue.Mutation) bool {
	if left.Key != right.Key || left.Type != keyvalue.MutationPut || right.Type != keyvalue.MutationPut ||
		left.Prefix || right.Prefix || string(left.Value) != marker || string(right.Value) != marker {
		return false
	}
	remainder, ok := strings.CutPrefix(left.Key, prefix)
	if !ok {
		return false
	}
	name, id, ok := strings.Cut(remainder, "/")
	if !ok {
		return false
	}
	switch name {
	case "environment":
		return ids.Validate(ids.KindEnvironment, id) == nil
	case "tenant":
		return ids.Validate(ids.KindTenant, id) == nil
	default:
		return false
	}
}

type Reader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

// ReadAt returns exact comparisons at the caller's fixed revision. An absent
// marker is an absence comparison only. Compressed admission will require a
// positive marker and verified participation by all authority writers.
func ReadAt(ctx context.Context, reader Reader, revision int64, scopes ...Scope) ([]keyvalue.Condition, error) {
	keys, err := scopeKeys(scopes)
	if err != nil {
		return nil, err
	}
	if ctx == nil || reader == nil || revision <= 0 || len(keys) == 0 {
		return nil, conflict("Git Group authority requires a fixed scoped snapshot")
	}
	read, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return nil, conflict("Git Group authority snapshot is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	guards := make([]keyvalue.Condition, 0, len(keys))
	for index, key := range keys {
		value := read.Values[index]
		if value != nil && (value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision ||
			string(value.Value) != marker) {
			return nil, conflict("Git Group authority marker is invalid")
		}
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(value)})
	}
	return guards, nil
}

func scopeKeys(scopes []Scope) ([]string, error) {
	seen := make(map[Scope]struct{}, len(scopes))
	keys := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		if scope.kind == "" || ids.Validate(scope.kind, scope.id) != nil {
			return nil, conflict("Git Group authority scope is invalid")
		}
		if _, exists := seen[scope]; !exists {
			keys = append(keys, scope.Key())
			seen[scope] = struct{}{}
		}
	}
	return keys, nil
}

func conflict(message string) error { return errs.New(errs.KindStateConflict, message) }
