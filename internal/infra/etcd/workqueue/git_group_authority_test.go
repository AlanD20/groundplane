package workqueue

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestJoinChangesFoldsOnlyExactGitGroupAuthorityMarkerPuts(t *testing.T) {
	scope := gitgroupauthority.Tenant(ids.New(ids.KindTenant))
	markers, err := gitgroupauthority.AppendMutations(nil, scope)
	if err != nil || len(markers) != 1 {
		t.Fatalf("could not prepare scoped marker: %v", err)
	}
	first := Change{Conditions: []keyvalue.Condition{{Key: "/authority/expected", ModRevision: 4}}, Mutations: markers}
	joined, err := JoinChanges(first, Change{Mutations: markers})
	if err != nil || len(joined.Mutations) != 1 || joined.Mutations[0].Key != scope.Key() {
		t.Fatalf("exact same-scope authority writes did not fold: %v", err)
	}
	for name, invalid := range map[string]keyvalue.Mutation{
		"delete":             {Type: keyvalue.MutationDelete, Key: scope.Key()},
		"prefix delete":      {Type: keyvalue.MutationDelete, Key: "/v1/runtime/git-group-authority/", Prefix: true},
		"noncanonical value": {Type: keyvalue.MutationPut, Key: scope.Key(), Value: []byte("other")},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := JoinChanges(first, Change{Mutations: []keyvalue.Mutation{invalid}}); err == nil {
				t.Fatal("conflicting marker mutation merged")
			}
		})
	}
	ordinary := Change{Conditions: first.Conditions, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: "/authority/ordinary", Value: []byte("v1")},
	}}
	if _, err := JoinChanges(ordinary, ordinary); err == nil {
		t.Fatal("duplicate ordinary writes merged")
	}
}
