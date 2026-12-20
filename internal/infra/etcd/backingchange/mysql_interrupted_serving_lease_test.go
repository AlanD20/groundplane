package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestMySQLServingReadbackLeaseFencesReceiptAndReplacement(t *testing.T) {
	_, _, forward, now := nativeCutoverFixture(t)
	replacement := forward.Executor
	replacement.Generation++
	basis := mysqlReadbackBasis{Forward: forward, Replacement: replacement, AnchorRevision: 11, Proof: testInput("a")}
	key := StateKey(forward.WorkID) + "/mysql-serving-readback"
	lease, replay, guard, err := prepareMySQLReadbackBasis(basis, nil, mysqlServingReadbackLeaseKind, key, 11, now)
	if err != nil || replay != 0 || guard.ModRevision != 0 || lease.AdmittedAt != now ||
		lease.ExpiresAt.Sub(now) != 2*time.Minute {
		t.Fatalf("fresh readback lease = %+v, revision %d, guard %+v, error %v", lease, replay, guard, err)
	}
	raw, err := encode(mysqlServingReadbackLeaseKind, lease)
	if err != nil {
		t.Fatal(err)
	}
	row := &keyvalue.KeyValue{Key: key, ModRevision: 12, Version: 1, Value: raw}
	saved, replay, guard, err := prepareMySQLReadbackBasis(
		basis,
		row,
		mysqlServingReadbackLeaseKind,
		key,
		12,
		now.Add(time.Second),
	)
	if err != nil || saved != lease || replay != 12 || guard.ModRevision != 12 {
		t.Fatalf("lease replay advanced admission: %+v, revision %d, guard %+v, error %v", saved, replay, guard, err)
	}
	next := basis
	next.Replacement.Generation++
	takeover, replay, guard, err := prepareMySQLReadbackBasis(
		next,
		row,
		mysqlServingReadbackLeaseKind,
		key,
		12,
		now.Add(time.Second),
	)
	if err != nil || takeover.Basis != next || takeover == lease || replay != 0 || guard.ModRevision != 12 {
		t.Fatalf(
			"replacement failed to supersede the exact lease: %+v, revision %d, guard %+v, error %v",
			takeover,
			replay,
			guard,
			err,
		)
	}
	expired, replay, guard, err := prepareMySQLReadbackBasis(
		basis,
		row,
		mysqlServingReadbackLeaseKind,
		key,
		12,
		lease.ExpiresAt,
	)
	if err != nil || expired.AdmittedAt != lease.ExpiresAt ||
		expired.ExpiresAt.Sub(expired.AdmittedAt) != 2*time.Minute ||
		replay != 0 ||
		guard.ModRevision != 12 {
		t.Fatalf("expired lease replayed: %+v, revision %d, guard %+v, error %v", expired, replay, guard, err)
	}
	substitute := basis
	substitute.Proof = testInput("b")
	if _, _, _, err := prepareMySQLReadbackBasis(substitute, row, mysqlServingReadbackLeaseKind, key, 12, now.Add(time.Second)); err == nil {
		t.Fatal("lease admitted readback against a substituted serving proof")
	}
	if _, _, _, err := prepareMySQLReadbackBasis(basis, row, mysqlServingReadbackLeaseKind, key, 12, now.Add(-time.Second)); err == nil {
		t.Fatal("lease replay accepted a time preceding the original admission")
	}
	row.ModRevision = basis.AnchorRevision
	if _, _, _, err := prepareMySQLReadbackBasis(basis, row, mysqlServingReadbackLeaseKind, key, 12, now.Add(time.Second)); err == nil {
		t.Fatal("lease predating the serving receipt reopened")
	}
}
