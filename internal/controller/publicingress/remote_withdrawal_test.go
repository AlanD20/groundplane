package publicingress

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestRemoteIngressWithdrawalRetainsBindAndRequiresCurrentApproval(t *testing.T) {
	ctx := t.Context()
	host, agent := ids.New(ids.KindHost), ids.New(ids.KindAgent)
	address := netip.MustParseAddr("192.0.2.30")
	authority, err := ingressexecution.NewRemoteAuthority(3, [16]byte{1}, &agentpb.ObservePublicIngress{
		HostId: host, AgentId: agent, EnrollmentGeneration: 2,
		Addresses: []string{address.String()}, PolicySha256: strings.Repeat("a", 64),
	}, &agentpb.PublicIngressObservation{})
	if err != nil {
		t.Fatal(err)
	}
	const routeKey = "/test/accepted-routes"
	const approvalKey = "/test/current-approval"
	routeGuard := keyvalue.Condition{Key: routeKey, ModRevision: 1}
	approvalGuard := keyvalue.Condition{Key: approvalKey, ModRevision: 1}
	store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{
		routeKey: {Key: routeKey, ModRevision: 1}, approvalKey: {Key: approvalKey, ModRevision: 1},
	}}
	approved := true
	observed := 0
	service := New(storage.NewRepository(store), authorityFunc(func(
		_ context.Context, host string, desired Desired,
	) (Capture, error) {
		observed++
		if !approved {
			return Capture{}, fmt.Errorf("remote Host policy unavailable")
		}
		return Capture{
			Input:  edge.Input{HostID: host, Revision: 1, Addresses: desired.Addresses},
			Guards: []keyvalue.Condition{routeGuard, approvalGuard}, Remote: authority,
			RemoteHostGuards: []keyvalue.Condition{approvalGuard},
		}, nil
	}))

	active := applyRemoteListenerForTest(
		t,
		service,
		store,
		host,
		Desired{Enabled: true, Addresses: []netip.Addr{address}},
		approvalGuard,
	)
	approved = false
	if _, err := service.Preflight(ctx, host, Desired{}); err == nil {
		t.Fatal("remote withdrawal fell back to local handling when approval disappeared")
	}
	approved = true
	if _, err := service.Preflight(
		ctx,
		host,
		Desired{Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.31")}},
	); err == nil {
		t.Fatal("remote withdrawal accepted different listener bindings")
	}
	stopped := applyRemoteListenerForTest(t, service, store, host, Desired{}, approvalGuard)
	if stopped.RuntimeID != active.RuntimeID || stopped.Revision <= active.Revision ||
		stopped.Digest != ingressexecution.WithdrawalDigest || observed != 5 {
		t.Fatalf(
			"remote withdrawal did not capture and stop the exact retained listener: %+v, reads %d",
			stopped,
			observed,
		)
	}
}

func applyRemoteListenerForTest(
	t *testing.T, service *Service, store *memoryStore, host string, desired Desired, approval keyvalue.Condition,
) storage.Receipt {
	t.Helper()
	ctx := t.Context()
	task := ids.New(ids.KindTask)
	review, err := service.Preflight(ctx, host, desired)
	if err != nil {
		t.Fatal(err)
	}
	pending, prep, err := service.PrepareBeginGuarded(
		ctx,
		host,
		task,
		review.Revision,
		review.ReviewToken,
		desired,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, prep)
	state, err := service.Read(ctx, host)
	if err != nil {
		t.Fatal(err)
	}
	plan := state.PendingPlan()
	if plan.Remote == nil || plan.Withdraw != !desired.Enabled || plan.Validate() != nil {
		t.Fatalf("prepared plan is not an exact remote transition: %+v", plan)
	}
	grant, err := service.PrepareAuthorizeRemote(ctx, state, task, []keyvalue.Condition{approval})
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, grant)
	receipt := storage.Receipt{RuntimeID: strings.Repeat("b", 64), Revision: pending.Revision, Digest: pending.Digest}
	settle, err := service.PrepareSettle(ctx, host, task, receipt, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, settle)
	return receipt
}
