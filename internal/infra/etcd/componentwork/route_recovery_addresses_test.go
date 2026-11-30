package componentwork

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/components"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/zones"
)

func TestRouteRecoveryToAbsentRouterKeepsComponentAddress(t *testing.T) {
	environment, router, zoneID := ids.New(ids.KindEnvironment), ids.New(ids.KindComponent), ids.New(ids.KindNetwork)
	zone := zones.Record{EnvironmentID: environment, Desired: core.Zone{
		ID: zoneID, Name: "frontend", Subnet: "10.40.0.0/28", OwnerKind: core.ZoneOwnerEnvironment, OwnerID: environment,
	}}
	const address = "10.40.0.2"
	current, err := components.NewRecord(core.Component{ID: router, Owner: core.ComponentOwnerEnvironment,
		OwnerID: environment, Kind: core.ComponentKindIngressCaddy, Enabled: true,
		GeneratedServices: []string{ids.New(ids.KindService)}, PinnedIPv4: address,
		Config: core.ComponentConfig{Caddy: &core.CaddyComponentConfig{ZoneIDs: []string{zoneID}}}})
	if err != nil {
		t.Fatal(err)
	}
	registry := networkreservations.ComponentAddressRegistry{Reservations: map[string]string{router: address}}
	value, err := networkreservations.EncodeComponentAddressRegistry(zone, registry)
	if err != nil {
		t.Fatal(err)
	}
	key := networkreservations.ComponentAddressRegistryKey(zoneID)
	const revision = 12
	repo := InputRepository{store: restoredAddressReader{key: key, value: value, revision: revision}}
	view := workqueue.View{
		ReadRevision: revision,
		Item:         workqueue.ItemSnapshot{Item: workexecution.Item{TargetID: router}},
	}
	capture := Capture{Current: current, Candidate: current, Zones: []zones.Record{zone}, Route: &RouteSettlement{}}
	change, err := repo.settleRestoredAddresses(t.Context(), view, capture)
	if err != nil || len(change.Conditions) != 1 ||
		change.Conditions[0] != (keyvalue.Condition{Key: key, ModRevision: revision}) ||
		len(change.Mutations) != 0 {
		t.Fatalf(
			"restoring a Route tried to release an address owned by the Component: %v, %+v",
			err,
			change.Conditions,
		)
	}
	capture.Route = nil
	ordinary, err := repo.settleRestoredAddresses(t.Context(), view, capture)
	if err != nil || len(ordinary.Mutations) != 1 || ordinary.Mutations[0].Key != key {
		t.Fatalf("ordinary Component recovery did not release its new address: %v", err)
	}
}

type restoredAddressReader struct {
	workqueue.Store
	key      string
	value    []byte
	revision int64
}

func (reader restoredAddressReader) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if len(request.Keys) != 1 || request.Keys[0] != reader.key || request.Revision != reader.revision {
		return nil, conflict("address recovery read changed its captured authority")
	}
	return &keyvalue.GetManyResult{ReadRevision: reader.revision, Values: []*keyvalue.KeyValue{{
		Key: reader.key, ModRevision: reader.revision, Value: append([]byte(nil), reader.value...),
	}}}, nil
}
