package publicingress

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestRemoteIngressApprovalFencesControllerReplacement(t *testing.T) {
	store := &gitRefreshStore{revision: 1, records: make(map[string]*keyvalue.KeyValue)}
	repository := NewRepository(store)
	writer := workexecution.Identity{Executor: workexecution.Controller, Generation: 1}
	host := ids.New(ids.KindHost)
	old := []RemoteHostApproval{{HostID: host, PolicyDigest: strings.Repeat("a", 64)}}
	next := []RemoteHostApproval{{HostID: host, PolicyDigest: strings.Repeat("b", 64)}}
	setController := func(identity workexecution.Identity) {
		t.Helper()
		body, err := workqueue.EncodeExecutor(workqueue.ExecutorRecord{Identity: identity, Ready: true, Capacity: 1,
			Operations: []workexecution.Operation{workexecution.Release}})
		if err != nil {
			t.Fatal(err)
		}
		result, err := store.Transact(t.Context(), nil, []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: workqueue.ExecutorKey(identity), Value: body,
		}})
		if err != nil || !result.Succeeded {
			t.Fatalf("could not register ready Controller: %v", err)
		}
	}
	setController(writer)
	if err := repository.PublishRemoteApprovals(t.Context(), writer, old); err != nil {
		t.Fatal(err)
	}
	revision := store.revision
	if err := repository.PublishRemoteApprovals(t.Context(), writer, old); err != nil || store.revision != revision {
		t.Fatalf("exact startup replay should leave the approval revision unchanged: %v", err)
	}
	if err := repository.PublishRemoteApprovals(t.Context(), writer, next); err == nil {
		t.Fatal("Controller replaced its immutable startup approval")
	}
	guards, err := repository.RemoteApprovalConditions(t.Context(), writer, host, old[0].PolicyDigest, revision)
	if err != nil || len(guards) != 2 {
		t.Fatalf("missing approval and Controller comparisons: %+v, %v", guards, err)
	}
	replacement := writer
	replacement.Generation++
	setController(replacement)
	result, err := store.Transact(t.Context(), guards, nil)
	if err != nil || result.Succeeded {
		t.Fatalf("a stale review passed the native Start comparisons: %+v, %v", result, err)
	}
	if _, err := repository.RemoteApprovalConditions(t.Context(), replacement, host, old[0].PolicyDigest, store.revision); err == nil {
		t.Fatal("replacement Controller adopted predecessor approval")
	}
	if err := repository.PublishRemoteApprovals(t.Context(), replacement, next); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.RemoteApprovalConditions(t.Context(), replacement, host, next[0].PolicyDigest, store.revision); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.RemoteApprovalConditions(t.Context(), replacement, host, old[0].PolicyDigest, store.revision); err == nil {
		t.Fatal("replaced policy digest remained admitted")
	}
}
