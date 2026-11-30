package publicingress

import (
	"context"
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPreviewAuthorityStopsStaleNativeIngressStart(t *testing.T) {
	ctx := t.Context()
	const previewKey = "/v1/pr-previews/closed-generation"
	for _, advance := range []string{"before-start-read", "between-read-and-grant", "after-native-grant"} {
		t.Run(advance, func(t *testing.T) {
			store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{
				previewKey: {Key: previewKey, ModRevision: 1},
			}}
			service := New(storage.NewRepository(store), authorityFunc(func(
				_ context.Context, host string, desired Desired,
			) (Capture, error) {
				return Capture{
					Input:  edge.Input{HostID: host, Revision: 1, Addresses: desired.Addresses},
					Guards: []keyvalue.Condition{{Key: "/no-tunnel-owner"}},
				}, nil
			}))
			host, task := ids.New(ids.KindHost), ids.New(ids.KindTask)
			desired := Desired{Enabled: true, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.20")}}
			review, err := service.Preflight(ctx, host, desired)
			if err != nil {
				t.Fatal(err)
			}
			guard := keyvalue.Condition{Key: previewKey, ModRevision: 1}
			pending, change, err := service.PrepareBeginGuarded(
				ctx,
				host,
				task,
				review.Revision,
				review.ReviewToken,
				desired,
				[]keyvalue.Condition{guard},
			)
			if err != nil {
				t.Fatal(err)
			}
			commitChange(t, store, change)
			advanceAuthority := func() {
				commitChange(t, store, workqueue.Change{
					Conditions: []keyvalue.Condition{guard},
					Mutations: []keyvalue.Mutation{
						{Key: previewKey, Type: keyvalue.MutationPut, Value: []byte("next")},
					},
				})
			}
			if advance == "before-start-read" {
				advanceAuthority()
			}
			_, grant, err := service.PrepareAuthorize(ctx, host, task)
			if advance == "before-start-read" {
				if err == nil {
					t.Fatal("a stale lifecycle passed the native Start read")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if advance == "between-read-and-grant" {
				advanceAuthority()
				result, err := store.Transact(ctx, grant.Conditions, grant.Mutations)
				if err != nil || result.Succeeded {
					t.Fatalf("stale Start CAS committed: result=%+v err=%v", result, err)
				}
				return
			}
			commitChange(t, store, grant)
			advanceAuthority()
			receipt := storage.Receipt{
				RuntimeID: strings.Repeat("a", 64),
				Revision:  pending.Revision,
				Digest:    pending.Digest,
			}
			applied, err := service.Settle(ctx, host, task, receipt, nil)
			if err != nil || applied.Pending != nil || applied.Applied == nil ||
				len(applied.Applied.ForwardGuards) != 0 {
				t.Fatalf("already-authorized result failed to settle or retained stale guards: %+v %v", applied, err)
			}
		})
	}
}
