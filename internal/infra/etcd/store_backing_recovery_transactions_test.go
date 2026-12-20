package etcd

import (
	"fmt"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestBackingRecoveryStoreRetainsPrefixFencesAndBoundedFailureRead(t *testing.T) {
	ctx := t.Context()
	conditions := []keyvalue.Condition{{Key: "/consumer-effects/", Prefix: true}}
	for i := range 87 {
		conditions = append(conditions, keyvalue.Condition{Key: fmt.Sprintf("/authority/%03d", i), ModRevision: 7})
	}
	mutations := make([]keyvalue.Mutation, 17)
	for i := range mutations {
		mutations[i] = keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   fmt.Sprintf("/publication/%03d", i),
			Value: []byte("published"),
		}
	}
	backend := &fakeClient{transactionResponse: &clientv3.TxnResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: 12}, Succeeded: true,
	}}
	store, err := newStore(backend, "/groundplane/")
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.TransactBackingRecovery(ctx, conditions, mutations)
	if err != nil || !result.Succeeded || result.Revision != 12 {
		t.Fatalf("large recovery decision did not commit: %v, %v", result, err)
	}
	prefix := "/groundplane/consumer-effects/"
	first := backend.transaction.conditions[0]
	if string(first.Key) != prefix || string(first.RangeEnd) != clientv3.GetPrefixRangeEnd(prefix) ||
		len(
			backend.transaction.conditions,
		) != len(
			conditions,
		) || len(backend.transaction.operations) != len(mutations) || len(backend.transaction.otherwise) != 0 {
		t.Fatal("atomic recovery transaction lost exact source or consumer authority")
	}
	backend.transactionResponse = &clientv3.TxnResponse{Header: &etcdserverpb.ResponseHeader{Revision: 13}}
	result, err = store.TransactBackingRecovery(ctx, conditions, mutations)
	if err != nil || result.Succeeded || result.Revision != 13 || len(result.FailureReads) != 0 {
		t.Fatalf("failed comparison did not preserve its exact rejected revision: %v, %v", result, err)
	}
	withImage := imagefence.WithScope(ctx)
	if err := imagefence.Capture(withImage, 7); err != nil {
		t.Fatal(err)
	}
	backend.transactionResponse.Responses = []*etcdserverpb.ResponseOp{{
		Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: &etcdserverpb.RangeResponse{
			Kvs: []*mvccpb.KeyValue{{Key: []byte("/groundplane" + imagefence.Key), ModRevision: 9}},
		}},
	}}
	if _, err := store.TransactBackingRecovery(withImage, conditions, mutations); !isKind(
		err,
		errs.KindResourceInUse,
	) ||
		len(backend.transaction.otherwise) != 1 ||
		string(backend.transaction.otherwise[0].KeyBytes()) != "/groundplane"+imagefence.Key {
		t.Fatalf("failed image fence lost its exact rejection evidence: %v", err)
	}
	backend.transaction = nil
	for i := range 24 {
		conditions = append(conditions, keyvalue.Condition{Key: fmt.Sprintf("/extra/%03d", i)})
	}
	if _, err := store.TransactBackingRecovery(ctx, conditions, mutations); !isKind(err, errs.KindValidationFailed) ||
		backend.transaction != nil {
		t.Fatalf("129-operation recovery reached etcd: %v", err)
	}
}
