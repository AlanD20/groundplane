package etcd

import (
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	testblueprints "github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	testcomponents "github.com/AlanD20/groundplane/internal/infra/etcd/components"
	testenvironmentprojection "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	testhierarchy "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	testservices "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	testzones "github.com/AlanD20/groundplane/internal/infra/etcd/zones"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestManagedBackingCreationUsesTheReservedTwoNetworkRegistry(t *testing.T) {
	const (
		projectID = "prj_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		envID     = "env_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		clientID  = "net_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		privateID = "net_01ARZ3NDEKTSV4RRFFQ69G5FAW"
		hostID    = "host_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	)
	environment := testhierarchy.EnvironmentRecord{ID: envID, ProjectID: projectID, NetworkPool: "10.40.1.0/24"}
	client := testzones.Record{
		EnvironmentID: envID,
		Desired: core.Zone{ID: clientID, Name: "clients", Subnet: "10.40.1.0/25",
			OwnerID: projectID, OwnerKind: core.ZoneOwnerBackingProject},
	}
	upstream := testzones.Record{
		EnvironmentID: envID,
		Desired: core.Zone{ID: privateID, Name: "upstream", Subnet: "10.40.1.128/29",
			Internal: true, OwnerID: projectID, OwnerKind: core.ZoneOwnerBackingProject},
	}
	pools, err := recordcodec.Encode("environment_pool_registry", networkreservations.EnvironmentPoolRegistry{
		Reservations: map[string]string{envID: environment.NetworkPool},
	})
	if err != nil {
		t.Fatal(err)
	}
	zones, err := recordcodec.Encode("zone_pool_registry", networkreservations.ZonePoolRegistry{
		Reservations: map[string]string{clientID: client.Desired.Subnet, privateID: upstream.Desired.Subnet},
	})
	if err != nil {
		t.Fatal(err)
	}
	poolKey, zoneKey := networkreservations.EnvironmentPoolRegistryKey, networkreservations.ZonePoolRegistryKey(envID)
	const image = "postgres:16-alpine"
	host := hostbindings.Binding{HostID: hostID}
	placement := backingservices.ManagedPostgresPlacement{
		Placement:    workexecution.Placement{Executor: workexecution.Agent, HostID: hostID},
		Environment:  environment,
		Networks:     networkreservations.ManagedPostgresNetworks{Consumer: client, Upstream: upstream},
		Images:       backingservices.ManagedPostgresPlacementImages{Host: host, PostgresReference: image},
		ReadRevision: 17,
		Change: workqueue.Change{Conditions: []keyvalue.Condition{{Key: poolKey, ModRevision: 15}, {Key: zoneKey}},
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: poolKey, Value: pools},
				{Type: keyvalue.MutationPut, Key: zoneKey, Value: zones},
			}},
	}
	creation := BackingServiceCreation{
		Project:          testhierarchy.ProjectRecord{ID: projectID},
		Environment:      environment,
		Zone:             client,
		Service:          testservices.ServiceRecord{Desired: core.Service{Image: image}},
		ManagedPlacement: &placement,
	}
	if err := validateManagedBackingCreationNetworks(creation); err != nil {
		t.Fatal(err)
	}
	change, err := (&HierarchyRepository{}).prepareBackingCreationNetworks(t.Context(), creation, host)
	if err != nil || len(change.Mutations) != 2 ||
		!slices.Contains(change.Conditions, keyvalue.Condition{Key: poolKey, ModRevision: 15}) ||
		!slices.ContainsFunc(
			change.Conditions,
			func(guard keyvalue.Condition) bool { return strings.HasSuffix(guard.Key, "/"+privateID) },
		) {
		t.Fatalf("creation lost the atomic network reservation and guards: %v", err)
	}
	keyvalue.ClearMutationValues(change.Mutations)
	if err := validateManagedBackingCreationNetworks(creation); err != nil {
		t.Fatalf("preparing the transaction changed the sealed placement: %v", err)
	}
	placement.Change.Mutations[1].Key = poolKey
	if err := validateManagedBackingCreationNetworks(creation); err == nil {
		t.Fatal("creation accepted two writes to the pool registry in place of its private network reservation")
	}
}

func TestValidateBackingServiceComponentsRejectsNonEmpty(t *testing.T) {
	t.Parallel()
	err := validateBackingServiceComponents([]testcomponents.Record{{}})
	if err == nil {
		t.Fatal("validateBackingServiceComponents() accepted non-empty Components")
	}
	if kind, ok := errs.KindOf(err); !ok || kind != errs.KindValidationFailed ||
		!strings.Contains(err.Error(), "zero Environment Components") {
		t.Fatalf("validateBackingServiceComponents() error = %v, want validation rejection", err)
	}
}

// Rationale: backing bootstrap publishes the complete facade atomically. Its
// selected branch has its scoped 128-operation allowance while compare, success,
// and failure arms together remain within the unchanged full request envelope.
func TestBackingServicePublicationBudgetPreservesAtomicFacadeEnvelope(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name             string
		comparisons      int
		successMutations int
		failureReads     int
		wantError        bool
	}{
		{name: "current facade", comparisons: 43, successMutations: 37, failureReads: 43},
		{name: "current Valkey facade with deferred failure evidence", comparisons: 46, successMutations: 40},
		{name: "exact selected and request bounds", comparisons: 32, successMutations: 64, failureReads: 32},
		{name: "native PostgreSQL facade", comparisons: 50, successMutations: 58},
		{name: "native Valkey facade", comparisons: 48, successMutations: 52},
		{name: "exact backing selected bound", comparisons: 48, successMutations: 80},
		{name: "selected branch overflow", comparisons: 1, successMutations: 128, wantError: true},
		{name: "full request overflow", comparisons: 43, successMutations: 43, failureReads: 43, wantError: true},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := validateBackingServicePublicationOperationCounts(
				test.comparisons,
				test.successMutations,
				test.failureReads,
			)
			if test.wantError && !isKind(err, errs.KindValidationFailed) {
				t.Fatalf("publication budget error = %v", err)
			}
			if !test.wantError && err != nil {
				t.Fatalf("publication budget error = %v", err)
			}
		})
	}
}

func TestBackingServiceCreationValidatesDesiredTopology(t *testing.T) {
	t.Parallel()
	const (
		projectID     = "prj_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		environmentID = "env_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		serviceID     = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		networkID     = "net_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		volumeID      = "vol_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		taskID        = "task_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	)
	zone := core.Zone{
		ID: networkID, Name: "database", Subnet: "10.40.1.0/24",
		OwnerKind: core.ZoneOwnerBackingProject, OwnerID: projectID,
	}
	service := core.Service{
		ID: serviceID, Name: "postgres", Image: "postgres:16-alpine",
		Strategy: core.StrategyRecreate, Adapter: "postgres", AdapterVersion: "16", Command: []string{"postgres"},
		Mounts: []core.Mount{{Volume: volumeID, Mount: "/var/lib/postgresql/data"}},
	}
	creation := BackingServiceCreation{
		Project:     testhierarchy.ProjectRecord{ID: projectID},
		Environment: testhierarchy.EnvironmentRecord{ID: environmentID},
		Zone:        testzones.Record{EnvironmentID: environmentID, Desired: zone},
		Service: testservices.ServiceRecord{
			EnvironmentID: environmentID, BackingNetworkID: networkID, Desired: service,
		},
		Claim: testblueprints.EnvironmentBlueprintStageClaim{
			EnvironmentID: environmentID, RevisionID: taskID, TaskID: taskID,
			SourceKind: testblueprints.EnvironmentBlueprintSourceApply, RenderGeneration: 1,
		},
		Revision: testblueprints.EnvironmentDesiredRevisionIdentity{EnvironmentID: environmentID, RevisionID: taskID},
		Task:     workexecution.Task{ID: taskID},
		Projection: testenvironmentprojection.EnvironmentComposeProjection{
			EnvironmentID: environmentID, RevisionID: taskID, RenderGeneration: 1,
			ComposeArtifact: []byte{1},
			DesiredZones: []testenvironmentprojection.EnvironmentZoneProjection{
				{EnvironmentID: environmentID, Desired: zone},
			},
			DesiredServices: []testservices.EnvironmentServiceProjection{{
				EnvironmentID: environmentID, BackingNetworkID: networkID, Desired: service,
			}},
			Volumes: []testenvironmentprojection.EnvironmentVolumeIdentity{{ID: volumeID}},
			VolumeMounts: []testenvironmentprojection.EnvironmentServiceVolumeMount{{
				ServiceID: serviceID, VolumeID: volumeID, Target: "/var/lib/postgresql/data",
			}},
		},
	}
	if err := validateBackingServiceProjection(creation); err != nil {
		t.Fatalf("validateBackingServiceProjection() error = %v", err)
	}

	changedService := creation
	changedService.Projection.DesiredServices = append(
		[]testservices.EnvironmentServiceProjection(nil), creation.Projection.DesiredServices...,
	)
	changedService.Projection.DesiredServices[0].Desired.Image = "postgres:17-alpine"
	if err := validateBackingServiceProjection(changedService); err == nil {
		t.Fatal("validateBackingServiceProjection() accepted a changed desired Service")
	}

	changedZone := creation
	changedZone.Projection.DesiredZones = append(
		[]testenvironmentprojection.EnvironmentZoneProjection(nil), creation.Projection.DesiredZones...,
	)
	changedZone.Projection.DesiredZones[0].Desired.Internal = true
	if err := validateBackingServiceProjection(changedZone); err == nil {
		t.Fatal("validateBackingServiceProjection() accepted a changed desired Zone")
	}
}
