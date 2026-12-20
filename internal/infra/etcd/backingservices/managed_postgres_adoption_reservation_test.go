package backingservices

import (
	"maps"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/zones"
)

func TestManagedPostgresAdoptionReservationPreservesZonesAndRejectsRacingOwner(t *testing.T) {
	const readRevision = 42
	project, environment := ids.New(ids.KindProject), ids.New(ids.KindEnvironment)
	env := hierarchy.EnvironmentRecord{ID: environment, ProjectID: project, Name: "main", NetworkPool: "10.96.0.0/23",
		VolumeDir: "/groundplane/platform/" + project + "/" + environment, ProvisioningState: hierarchy.EnvironmentProvisioningReady,
		CreateTaskID: ids.New(ids.KindTask), CreatedAt: time.Now().UTC()}
	consumer, err := zones.NewRecord(environment, core.Zone{ID: ids.New(ids.KindNetwork), Name: "backing",
		Subnet: "10.96.0.0/24", OwnerKind: core.ZoneOwnerBackingProject, OwnerID: project})
	if err != nil {
		t.Fatal(err)
	}
	old := map[string]string{consumer.Desired.ID: consumer.Desired.Subnet, ids.New(ids.KindNetwork): "10.96.1.0/29"}
	pool, err := recordcodec.Encode("zone_pool_registry", networkreservations.ZonePoolRegistry{Reservations: old})
	if err != nil {
		t.Fatal(err)
	}
	zoneKey := networkreservations.ZonePoolRegistryKey(environment)
	ownerKey := ManagedPostgresAdoptionReservationKey(project)
	rows := map[string]*keyvalue.KeyValue{zoneKey: {Key: zoneKey, Version: 2, ModRevision: 39, Value: pool}}
	store := &managedPromotionTestReader{revision: readRevision, rows: rows}
	repository := &Repository{store: store}
	owner := BackupOwner{Record: Record{ProjectID: project}, ReadRevision: readRevision}
	upstreamID := ids.New(ids.KindNetwork)
	prepared, err := networkreservations.NewPlanner(store).
		PrepareManagedPostgresAdoptionUpstream(t.Context(), env, consumer, upstreamID, readRevision)
	if err != nil {
		t.Fatal(err)
	}
	if prepared.Networks.Upstream.Desired.Subnet != "10.96.1.8/29" ||
		prepared.Networks.PrimaryIP.String() != "10.96.1.10" ||
		prepared.Networks.ProxyIP.String() != "10.96.1.11" ||
		prepared.Networks.SpareIP.String() != "10.96.1.12" {
		t.Fatalf("adoption ignored an occupied private range: %+v", prepared.Networks)
	}
	approved := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	guards := append(prepared.Change.Conditions, keyvalue.Condition{Key: ManagedPostgresInstallationKey(project)})
	reservation, err := repository.prepareReviewedManagedPostgresAdoption(
		t.Context(),
		owner,
		[]byte("tested separately"),
		approved,
		guards,
		prepared,
	)
	if err != nil {
		t.Fatal(err)
	}
	// Execute the native compare set against exact snapshots, including races
	// where one row advances independently or a second owner already exists.
	commit := func(change workqueue.Change) bool {
		for _, condition := range change.Conditions {
			if !keyvalue.ConditionMatchesRead(condition, rows[condition.Key]) {
				return false
			}
		}
		for _, mutation := range change.Mutations {
			rows[mutation.Key] = &keyvalue.KeyValue{
				Key:         mutation.Key,
				ModRevision: readRevision + 1,
				Version:     1,
				Value:       mutation.Value,
			}
		}
		return true
	}
	rows[zoneKey].ModRevision++
	if commit(reservation) || rows[ownerKey] != nil {
		t.Fatal("stale Zone index admitted an orphaned plan")
	}
	rows[zoneKey].ModRevision--
	if !commit(reservation) || rows[ownerKey] == nil || rows[ownerKey].ModRevision != rows[zoneKey].ModRevision {
		t.Fatal("plan and upstream reservation did not publish together")
	}
	saved, err := recordcodec.Decode[networkreservations.ZonePoolRegistry](rows[zoneKey].Value, "zone_pool_registry")
	expected := maps.Clone(old)
	expected[upstreamID] = "10.96.1.8/29"
	if err != nil || !maps.Equal(saved.Reservations, expected) {
		t.Fatalf("adoption modified an existing Zone or lost its own reservation: %+v %v", saved, err)
	}
	// The separate immutable owner guard still rejects a duplicate even if
	// the subnet compare is made current for the attempted transaction.
	store.revision = readRevision + 1
	owner.ReadRevision = store.revision
	verify := func() error {
		return networkreservations.NewPlanner(store).VerifyManagedPostgresAdoptionUpstream(t.Context(), environment,
			consumer.Desired.ID, upstreamID, netip.MustParsePrefix(consumer.Desired.Subnet), netip.MustParsePrefix("10.96.1.8/29"),
			store.revision, store.revision)
	}
	if err := verify(); err != nil {
		t.Fatal(err)
	}
	rows[zoneKey].ModRevision--
	if err := verify(); err == nil {
		t.Fatal("an unrelated Zone index revision satisfied the publication witness")
	}
	rows[zoneKey].ModRevision++
	guards[0].ModRevision = store.revision
	if _, err := repository.prepareReviewedManagedPostgresAdoption(t.Context(), owner, []byte("different"), approved, guards, prepared); err == nil {
		t.Fatal("duplicate adoption prepared a second plan")
	}
	reservation.Conditions[0].ModRevision = store.revision
	if commit(reservation) {
		t.Fatal("duplicate adoption replaced the immutable owner")
	}
}
