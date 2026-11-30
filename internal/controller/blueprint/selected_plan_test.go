package blueprint

import (
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestSelectedBlueprintKeepsUnrelatedDesiredAndReconcilesRunningSelection(t *testing.T) {
	fixture := planAuthoredServiceFixture(t, authoredServiceEnvelope+
		"services:\n  api:\n    image: registry.example/api:v1\n    depends_on: [database]\n"+
		"  database: {image: registry.example/database:v1}\n"+
		"  worker: {image: registry.example/worker:v1}\n", nil)
	full := blueprintunits.DesiredPlan{
		EnvironmentID: fixture.environmentID, ParentTaskID: fixture.parentID, Complete: true, Units: fixture.units,
	}
	baseline := appliedSelectedFixture(full.Units)
	identities := projectionrecord.EnvironmentOwnedIdentities{Services: []projectionrecord.OwnedIdentity{
		{ID: fixture.services["api"].ID, Name: "api"},
		{ID: fixture.services["database"].ID, Name: "database"},
		{ID: fixture.services["worker"].ID, Name: "worker"},
	}}
	retained, work, serviceID, err := scopeAuthoredPlan(
		full, baseline, projectionrecord.EnvironmentDesiredInput{}, identities, "api",
	)
	if err != nil || serviceID != fixture.services["api"].ID || len(work.Units) != 1 ||
		work.Units[0].Target != fixture.services["api"] || len(retained.Units) != len(full.Units) {
		t.Fatalf("unexpected full plan or executable scope: retained=%#v work=%#v service=%q error=%v",
			retained, work, serviceID, err)
	}
	for index, unit := range full.Units {
		after := retained.Units[index]
		if unit.Target != after.Target || unit.Fingerprint != after.Fingerprint ||
			!slices.Equal(unit.Reads, after.Reads) || !slices.Equal(unit.Writes, after.Writes) {
			t.Fatalf("unit identity or exact desired inputs changed: original=%#v retained=%#v", unit, after)
		}
		if unit.Target == fixture.services["api"] {
			if len(unit.After) == 0 || len(work.Units[0].After) != 0 {
				t.Fatal(
					"selected Service must execute after the exact settled predecessor with no additional dependency Work",
				)
			}
		} else if !slices.Equal(unit.After, after.After) {
			t.Fatalf("unselected dependency ordering changed for %s", unit.Target.ID)
		}
	}
	for _, target := range []blueprintunits.ResourceKey{fixture.services["database"], fixture.services["worker"]} {
		t.Run(target.ID, func(t *testing.T) {
			stale := baseline
			stale.Applied = slices.Clone(stale.Applied)
			for index := range stale.Applied {
				if stale.Applied[index].Record.Target == target {
					stale.Applied[index].Revision = 0
				}
			}
			if _, _, _, err := scopeAuthoredPlan(full, stale, projectionrecord.EnvironmentDesiredInput{}, identities, "api"); err == nil {
				t.Fatal("unacknowledged dependency or unselected Service was accepted")
			}
		})
	}
}

func TestSelectedBlueprintOrdersOnlyExclusivePendingEntry(t *testing.T) {
	now := time.Date(2026, 9, 2, 12, 0, 0, 0, time.UTC)
	api := blueprintunits.ResourceKey{Kind: ids.KindService, ID: ids.NewAt(ids.KindService, now, 1)}
	worker := blueprintunits.ResourceKey{Kind: ids.KindService, ID: ids.NewAt(ids.KindService, now, 2)}
	secret := blueprintunits.ResourceKey{Kind: ids.KindEnvEntry, ID: ids.NewAt(ids.KindEnvEntry, now, 3)}
	base := blueprintunits.Unit{Target: worker, Writes: []blueprintunits.ResourceKey{worker}, Fingerprint: "worker"}
	full := blueprintunits.DesiredPlan{Complete: true, Units: []blueprintunits.Unit{
		base,
		{Target: secret, Writes: []blueprintunits.ResourceKey{secret}, Fingerprint: "secret"},
		{Target: api, Reads: []blueprintunits.ResourceKey{secret}, Writes: []blueprintunits.ResourceKey{api},
			After: []blueprintunits.ResourceKey{secret}, Fingerprint: "api-with-secret"},
	}}
	identities := projectionrecord.EnvironmentOwnedIdentities{
		Services: []projectionrecord.OwnedIdentity{{Name: "api", ID: api.ID}, {Name: "worker", ID: worker.ID}},
		Entries:  []projectionrecord.OwnedIdentity{{Name: "TOKEN", ID: secret.ID}},
	}
	var desired projectionrecord.EnvironmentDesiredInput
	exclusive := core.EntrySpec{Kind: core.EntryKindEnv, Exposure: []string{"api"}, Secret: true,
		Source: core.EntrySourceSpec{SecretRef: ids.NewAt(ids.KindSecret, now, 4)}}
	desired.Input.Entries = map[string]core.EntrySpec{"TOKEN": exclusive}
	retained, work, _, err := scopeAuthoredPlan(
		full, appliedSelectedFixture([]blueprintunits.Unit{base}), desired, identities, "api",
	)
	if err != nil || len(retained.Units) != 3 || len(work.Units) != 2 ||
		work.Units[0].Target != secret || work.Units[1].Target != api ||
		!slices.Equal(work.Units[1].After, []blueprintunits.ResourceKey{secret}) {
		t.Fatalf("exclusive Entry or its selected Service was not ordered: %#v, error=%v", work, err)
	}
	if before, after, err := preserveUnselectedBlueprintEntries(nil, desired.Input.Entries, "api"); err != nil ||
		len(before) != 0 || len(after) != 0 {
		t.Fatalf(
			"exclusive Entry addition was rejected by authored scope: before=%#v after=%#v err=%v",
			before,
			after,
			err,
		)
	}
	shared := exclusive
	shared.Exposure = []string{"api", "worker"}
	desired.Input.Entries["TOKEN"] = shared
	if _, _, _, err := scopeAuthoredPlan(
		full, appliedSelectedFixture([]blueprintunits.Unit{base}), desired, identities, "api",
	); err == nil {
		t.Fatal("new shared Entry scheduled as if exclusive")
	}
	if _, _, err := preserveUnselectedBlueprintEntries(
		map[string]core.EntrySpec{"TOKEN": shared}, map[string]core.EntrySpec{"TOKEN": exclusive}, "api",
	); err == nil {
		t.Fatal("narrowing existing shared Entry exposure escaped scope validation")
	}
}

func appliedSelectedFixture(units []blueprintunits.Unit) blueprintunits.Snapshot {
	snapshot := blueprintunits.Snapshot{HeadRevision: 10, ReadRevision: 20}
	for _, unit := range units {
		snapshot.Applied = append(snapshot.Applied, keyvalue.Versioned[blueprintunits.AppliedRecord]{
			Revision: 15,
			Record: blueprintunits.AppliedRecord{Target: unit.Target, State: blueprintunits.Applied,
				Fingerprint: unit.Fingerprint},
		})
	}
	return snapshot
}
