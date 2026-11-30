package etcd

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestHierarchyDeletionFencesHostIngressAcquisition(t *testing.T) {
	targets := []struct {
		kind hierarchydeletion.HierarchyDeletionTargetKind
		op   hierarchydeletion.HierarchyDeletionOperationKind
	}{
		{hierarchydeletion.HierarchyDeletionTargetEnvironment, hierarchydeletion.HierarchyDeletionOperationEnvironment},
		{hierarchydeletion.HierarchyDeletionTargetProject, hierarchydeletion.HierarchyDeletionOperationProject},
		{hierarchydeletion.HierarchyDeletionTargetTenant, hierarchydeletion.HierarchyDeletionOperationTenant},
	}
	for _, target := range targets {
		t.Run(string(target.kind), func(t *testing.T) {
			for _, hostFirst := range []bool{true, false} {
				name := "deletion first"
				if hostFirst {
					name = "Host first"
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					testHierarchyIngressRace(t, target.kind, target.op, hostFirst)
				})
			}
		})
	}
}

func TestEmptyProjectDeletionFencesNewDescendantIngress(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, _, tenantID, projectID := newRunnerRepositoryFixture(t)
	deletions, err := newHierarchyDeletionRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	begin := hierarchyDeletionCreationTestBegin(
		runnerStorageTime(), hierarchydeletion.HierarchyDeletionTargetProject, projectID,
		hierarchydeletion.HierarchyDeletionOperationProject, "b",
	)
	empty, err := deletions.PrepareCapture(ctx, begin)
	if err != nil {
		t.Fatal(err)
	}
	environmentID := runnerTestEnvironment(t, store, tenantID, projectID)
	host := publicingress.State{HostID: ids.New(ids.KindHost)}
	read, err := store.Get(ctx, publicingress.Key(host.HostID))
	if err != nil {
		t.Fatal(err)
	}
	if err := publicingress.RequireActivePublicationEnvironment(ctx, store, environmentID, read.ReadRevision); err != nil {
		t.Fatal(err)
	}
	generation, err := publicingress.HostnameClaimGenerationCondition(ctx, store, read.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	edge := publicingress.NewRepository(store)
	_, err = edge.Replace(
		ctx,
		host,
		hierarchyIngressPublication(host, environmentID, false),
		[]keyvalue.Condition{generation},
	)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.Transact(ctx, empty.Authority.Conditions, empty.Authority.Mutations)
	if err != nil || result.Succeeded {
		t.Fatalf("empty Project capture committed after descendant Host publication: %+v / %v", result, err)
	}
	if _, err := deletions.PrepareCapture(ctx, begin); !isKind(err, errs.KindResourceInUse) {
		t.Fatalf("fresh Project capture missed its new claimed descendant: %v", err)
	}
}

func testHierarchyIngressRace(t *testing.T, kind hierarchydeletion.HierarchyDeletionTargetKind,
	operation hierarchydeletion.HierarchyDeletionOperationKind, hostFirst bool,
) {
	t.Helper()
	ctx := t.Context()
	store := newMemoryHierarchyStore()
	hierarchy, err := newHierarchyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	project, environment := createEnvironmentBlueprintOwners(t, hierarchy)
	environmentID := environment.Record.ID
	targetID := environmentID
	switch kind {
	case hierarchydeletion.HierarchyDeletionTargetProject:
		targetID = project.Record.ID
	case hierarchydeletion.HierarchyDeletionTargetTenant:
		targetID = project.Record.TenantID
	}
	deletions, err := newHierarchyDeletionRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	begin := hierarchyDeletionCreationTestBegin(
		environment.Record.CreatedAt.Add(time.Second),
		kind,
		targetID,
		operation,
		"b",
	)
	deletion, err := deletions.PrepareCapture(ctx, begin)
	if err != nil {
		t.Fatal(err)
	}
	source := environment.ReadRevision
	if err := publicingress.RequireActivePublicationEnvironment(ctx, store, environmentID, source); err != nil {
		t.Fatal(err)
	}
	generation, err := publicingress.HostnameClaimGenerationCondition(ctx, store, source)
	if err != nil {
		t.Fatal(err)
	}
	edge := publicingress.NewRepository(store)
	host := publicingress.State{HostID: ids.New(ids.KindHost)}
	proposed := hierarchyIngressPublication(
		host,
		environmentID,
		kind != hierarchydeletion.HierarchyDeletionTargetProject,
	)
	claim, err := edge.PrepareReplace(ctx, host, proposed, []keyvalue.Condition{generation})
	if err != nil {
		t.Fatal(err)
	}
	if !hostFirst {
		if _, err := captureHierarchyDeletionFixture(ctx, deletions, begin); err != nil {
			t.Fatalf("accept deletion: %v", err)
		}
		result, err := store.Transact(ctx, claim.Conditions, claim.Mutations)
		if err != nil || result.Succeeded {
			t.Fatalf("stale Host claim after deleting ancestor: %+v / %v", result, err)
		}
		snapshot, err := store.Get(ctx, publicingress.Key(host.HostID))
		if err != nil || !isKind(publicingress.RequireActivePublicationEnvironment(
			ctx, store, environmentID, snapshot.ReadRevision,
		), errs.KindStateConflict) || snapshot.Entry != nil {
			t.Fatalf("fresh Host review accepted a deleting ancestor: %+v / %v", snapshot, err)
		}
		return
	}
	if result, err := store.Transact(ctx, claim.Conditions, claim.Mutations); err != nil || !result.Succeeded {
		t.Fatalf("publish pending Host claim: %+v / %v", result, err)
	}
	if result, err := store.Transact(ctx, deletion.Authority.Conditions, deletion.Authority.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("stale deletion passed pending ownership: %+v / %v", result, err)
	}
	requireBlocked := func() {
		t.Helper()
		if _, err := deletions.PrepareCapture(ctx, begin); !isKind(err, errs.KindResourceInUse) {
			t.Fatalf("fresh deletion passed claimed public ingress: %v", err)
		}
	}
	requireBlocked()
	pending, err := edge.Read(ctx, host.HostID)
	if err != nil {
		t.Fatal(err)
	}
	applied := pending
	applied.Applied, applied.Pending = pending.Pending.Clone(), nil
	applied.Applied.Authorized = true
	applied.Active = &publicingress.Receipt{RuntimeID: strings.Repeat("a", 64),
		Revision: applied.Applied.Revision, Digest: applied.Applied.Digest}
	applied, err = edge.Replace(ctx, pending, applied, nil)
	if err != nil {
		t.Fatalf("settle live Host ingress: %v", err)
	}
	requireBlocked()
	withdrawn := publicingress.State{HostID: applied.HostID, Revision: applied.Revision, LastIssued: applied.LastIssued}
	if _, err := edge.Replace(ctx, applied, withdrawn, nil); err != nil {
		t.Fatalf("release exact ingress ownership: %v", err)
	}
	if _, err := captureHierarchyDeletionFixture(ctx, deletions, begin); err != nil {
		t.Fatalf("deletion after ingress claim release: %v", err)
	}
}

func hierarchyIngressPublication(host publicingress.State, environmentID string, router bool) publicingress.State {
	value := []byte("{}")
	claim := publicingress.Claim{Hostname: "app.example.test", EnvironmentID: environmentID}
	if router {
		claim.RouterComponentID = ids.New(ids.KindComponent)
	}
	host.LastIssued = 1
	host.Pending = &publicingress.Publication{
		TaskID: ids.New(ids.KindTask), Revision: 1, Digest: publicingress.Digest(value), Configuration: value,
		Desired: publicingress.Desired{Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.10")},
			RouteIDs: []string{ids.New(ids.KindRoute)}, Enabled: true},
		Claims: []publicingress.Claim{claim}, ReviewToken: strings.Repeat("b", 64),
	}
	return host
}
