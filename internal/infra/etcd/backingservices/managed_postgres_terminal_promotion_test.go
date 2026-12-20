package backingservices

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// BACK-16 covers preserving acknowledged database runtime evidence. Delayed
// Task finish must survive an advanced live head while refusing rewritten proof.
func TestManagedPostgresTerminalPromotionReopensExactImmutableAttempt(t *testing.T) {
	_, record := managedPromotionFixture(t)
	const terminalRevision, readRevision = 40, 100
	project := record.Plan.BackingProject
	key := ManagedPostgresPromotionKey(project, record.Terminal.TaskID)
	encoded, err := recordcodec.Encode(managedPostgresPromotionKind, record)
	if err != nil {
		t.Fatal(err)
	}
	row := &keyvalue.KeyValue{Key: key, ModRevision: terminalRevision, Version: 1, Value: encoded}
	store := &managedPromotionTestReader{revision: readRevision, rows: map[string]*keyvalue.KeyValue{key: row}}
	terminal := workqueue.AttemptSnapshot{Attempt: record.Terminal, Revision: terminalRevision}
	proof, err := ReadManagedPostgresTerminalPromotion(t.Context(), store, project, terminal, readRevision)
	if err != nil || proof.Condition != (keyvalue.Condition{Key: key, ModRevision: terminalRevision}) ||
		proof.Previous != record.Previous || proof.Switch != record.Switch || proof.ServingRevision != record.ServingRevision ||
		proof.RestartRevision != record.RestartRevision || proof.RestartProof != record.Serving.RestartProof ||
		proof.Topology.Proxy != record.Previous.Topology.Proxy || proof.Topology.Primary.ContainerID == record.Previous.Topology.Primary.ContainerID {
		t.Fatalf("delayed Managed promotion finish lost its immutable runtime witness: %+v %v", proof.Condition, err)
	}
	row.ModRevision++
	if _, err := ReadManagedPostgresTerminalPromotion(t.Context(), store, project, terminal, readRevision); err == nil {
		t.Fatal("promotion finish accepted evidence written independently of terminal Work")
	}
	row.ModRevision--
	changed := terminal.Attempt.FinishedAt.Add(time.Second)
	terminal.Attempt.FinishedAt = &changed
	if _, err := ReadManagedPostgresTerminalPromotion(t.Context(), store, project, terminal, readRevision); err == nil {
		t.Fatal("promotion finish accepted a substituted terminal acknowledgement")
	}
}
