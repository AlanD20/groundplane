package workqueue

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestPreviewNativeAuthoritySealsAdmissionAndFencesLaterStart(t *testing.T) {
	ctx := t.Context()
	store := &readAuthorizationStore{assignmentStore: &assignmentStore{
		revision: 1, values: make(map[string]keyvalue.KeyValue),
	}}
	queue, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	task := workexecution.Task{ID: ids.New(ids.KindTask), Action: workexecution.ActionFetch,
		Scope: workexecution.Scope{TenantID: ids.New(ids.KindTenant),
			ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment)}}
	const head = "/preview-fixture/head"
	const scripts = "/preview-fixture/scripts/"
	opened, err := store.Transact(
		ctx,
		nil,
		[]keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: head, Value: []byte{1}}},
	)
	if err != nil || !opened.Succeeded {
		t.Fatalf("persist preview source: %#v %v", opened, err)
	}
	captured := []keyvalue.Condition{{Key: head, ModRevision: opened.Revision}, {Key: scripts, Prefix: true}}
	binding, err := PreparePreviewForward(task, captured)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := queue.Commit(ctx, binding)
	if err != nil || !saved.Succeeded {
		t.Fatalf("seal native authority alongside admitted Task: %#v %v", saved, err)
	}
	start, err := queue.PreviewForwardConditions(ctx, task, saved.Revision)
	if err != nil || len(start) != 3 {
		t.Fatalf("read exact new-effect guards: %#v %v", start, err)
	}
	ordinary := task
	ordinary.ID = ids.New(ids.KindTask)
	if guards, err := queue.PreviewForwardConditions(ctx, ordinary, saved.Revision); err != nil || len(guards) != 0 {
		t.Fatalf("ordinary task acquired preview restrictions: %#v %v", guards, err)
	}
	if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: scripts + "unexpected", Value: []byte{1}},
	}); err != nil {
		t.Fatal(err)
	}
	result, err := queue.Commit(ctx, Change{Conditions: start, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: "/preview-fixture/start", Value: []byte{1}},
	}})
	if err != nil || result.Succeeded {
		t.Fatalf("new native effect committed after isolation changed: %#v %v", result, err)
	}
}
