package publicingress

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestPublicationCapacityIsCheckedBeforeAcceptedOwnership(t *testing.T) {
	t.Run("six Routes in one Environment fit", func(t *testing.T) {
		environment := ids.New(ids.KindEnvironment)
		fixture := newPublicationCapacityFixture(t, []string{
			environment, environment, environment, environment, environment, environment,
		}, 51)

		review, err := fixture.service.Preflight(t.Context(), fixture.hostID, fixture.desired)
		if err != nil {
			t.Fatal(err)
		}
		publication, change, err := fixture.service.PrepareBegin(
			t.Context(), fixture.hostID, ids.New(ids.KindTask), review.Revision, review.ReviewToken, fixture.desired,
		)
		if err != nil {
			t.Fatal(err)
		}
		joined, err := workqueue.JoinChanges(change)
		if err != nil {
			t.Fatal(err)
		}
		if operations := len(joined.Conditions) + len(joined.Mutations); operations != 71 ||
			operations+acceptedActionEnvelopeOperations > keyvalue.MaximumOperations {
			t.Fatalf("deduplicated Begin cost = %d, want fitting 71-operation publication", operations)
		}
		commitChange(t, fixture.store, change)
		assertRouterClaim(t, fixture.store, environment, fixture.routers[environment], fixture.hostID)
		state, err := fixture.service.Read(t.Context(), fixture.hostID)
		if err != nil || state.Pending == nil || state.Pending.TaskID != publication.TaskID ||
			fixture.store.transactions != 1 {
			t.Fatalf("ordinary Apply did not publish exactly once: state=%+v transactions=%d err=%v",
				state, fixture.store.transactions, err)
		}
	})

	t.Run("oversized review and Apply publish nothing", func(t *testing.T) {
		environments := make([]string, 6)
		for index := range environments {
			environments[index] = ids.New(ids.KindEnvironment)
		}
		fixture := newPublicationCapacityFixture(t, environments, 71)
		if _, err := fixture.service.Preflight(t.Context(), fixture.hostID, fixture.desired); !capacityError(err) {
			t.Fatalf("oversized Preflight error = %v, want atomic admission diagnostic", err)
		}
		assertNoPublicationWrites(t, fixture)

		fixture.guardCount = 39
		review, err := fixture.service.Preflight(t.Context(), fixture.hostID, fixture.desired)
		if err != nil {
			t.Fatal(err)
		}
		fixture.guardCount = 71
		if _, _, err := fixture.service.PrepareBegin(
			t.Context(), fixture.hostID, ids.New(ids.KindTask), review.Revision, review.ReviewToken, fixture.desired,
		); !capacityError(err) {
			t.Fatalf("oversized Apply error = %v, want atomic admission diagnostic", err)
		}
		assertNoPublicationWrites(t, fixture)
	})
}

type publicationCapacityFixture struct {
	service    *Service
	store      *memoryStore
	hostID     string
	desired    Desired
	routes     []edge.Route
	routers    map[string]string
	guardCount int
}

func newPublicationCapacityFixture(
	t *testing.T,
	environments []string,
	guardCount int,
) *publicationCapacityFixture {
	t.Helper()
	fixture := &publicationCapacityFixture{
		store:      &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{}},
		hostID:     ids.New(ids.KindHost),
		routers:    make(map[string]string),
		guardCount: guardCount,
	}
	fixture.desired = Desired{
		Enabled:   true,
		Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.20")},
	}
	for index, environmentID := range environments {
		routerID := fixture.routers[environmentID]
		if routerID == "" {
			routerID = ids.New(ids.KindComponent)
			fixture.routers[environmentID] = routerID
		}
		route := core.Route{
			ID: ids.New(ids.KindRoute), Host: fmt.Sprintf("route-%d.example.com", index), Path: "/",
			TargetServiceID: ids.New(ids.KindService), TargetPort: 8080, Exposure: "public",
		}
		fixture.desired.RouteIDs = append(fixture.desired.RouteIDs, route.ID)
		fixture.routes = append(fixture.routes, edge.Route{
			Source: route, EnvironmentID: environmentID,
			Endpoint: edge.Endpoint{
				Kind: edge.EndpointPublicRouter, HostID: fixture.hostID, EnvironmentID: environmentID,
				RouteID: route.ID, ServiceID: route.TargetServiceID, ReleaseID: ids.New(ids.KindDeployment),
				RouterComponentID: routerID,
				Address:           netip.MustParseAddrPort("10.5.1.2:80"), AcknowledgedRevision: 1,
			},
		})
	}
	slices.Sort(fixture.desired.RouteIDs)
	fixture.service = New(storage.NewRepository(fixture.store), authorityFunc(func(
		_ context.Context, hostID string, desired Desired,
	) (Capture, error) {
		guards := make([]keyvalue.Condition, fixture.guardCount)
		for index := range guards {
			guards[index].Key = fmt.Sprintf("/authority/%03d", index)
		}
		return Capture{Input: edge.Input{
			HostID: hostID, Revision: fixture.store.revision,
			Addresses: desired.Addresses, Routes: fixture.routes,
		}, Guards: guards}, nil
	}))
	return fixture
}

func capacityError(err error) bool {
	kind, _ := errs.KindOf(err)
	return kind == errs.KindValidationFailed && strings.Contains(err.Error(), "atomic admission limit")
}

func assertNoPublicationWrites(t *testing.T, fixture *publicationCapacityFixture) {
	t.Helper()
	if fixture.store.transactions != 0 || len(fixture.store.records) != 0 {
		t.Fatalf("rejected publication wrote ownership: transactions=%d records=%d",
			fixture.store.transactions, len(fixture.store.records))
	}
}
