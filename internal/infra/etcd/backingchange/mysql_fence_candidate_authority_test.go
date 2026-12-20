package backingchange

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLFenceCandidateAuthorityDoesNotOpenBeforeCommittedFence(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	generation := store.commit(t, grant.Change)
	owner, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	if proof, err := owner.ReadMySQLFenceCandidateAuthority(ctx, ref, store.revision, generation, now); err == nil ||
		proof.Launch != nil || len(proof.Conditions) != 0 || store.revision != generation {
		t.Fatal("only a real committed stage-2 grant may reopen candidate evidence")
	}
}

func TestMySQLFenceHistoricalAdoptionIsImmutableAndPrecedesFence(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	keys := mySQLFenceHistoryKeys(ref.WorkID)
	authority, handoff := mySQLFenceHandoffHistoryFixture(now)
	var records [mySQLHistoryRecords][]byte
	for index := range records {
		records[index] = []byte("upstream independently verified candidate authority")
	}
	for index, observed := range handoff {
		stage := executionplan.MySQLShutdownIntent + agentpb.BackingChangeMySQLHandoffStage(index)
		records[mySQLHistoryShutdown+index] = encodeMySQLFenceHistoryObservation(t, stage, observed)
	}
	for index, key := range keys {
		store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: records[index],
		}}})
	}
	fenceRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: GrantKey(ref.WorkID, 2), Value: []byte("committed fence"),
	}}})
	values, err := repository.readExact(ctx, store.revision, keys[:]...)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearValues(values)
	guards, err := mySQLFenceHistoryGuards(keys, values, store.revision, fenceRevision)
	if err != nil || len(guards) != len(keys) {
		t.Fatalf("the ordered history did not yield exact revision guards: %v", err)
	}
	readback, err := openMySQLFenceHandoffHistory(keys, values, store.revision, authority)
	if err != nil || !proto.Equal(readback.Shutdown, handoff[0].GetShutdownIntent()) ||
		!proto.Equal(
			readback.Stopped,
			handoff[1].GetCleanStop(),
		) || !proto.Equal(readback.Transfer, handoff[2].GetTransferIntent()) ||
		!proto.Equal(readback.Adopted, handoff[3].GetTransferred()) {
		t.Fatalf("advancing to FenceOriginal lost exact native handoff evidence: %v", err)
	}

	type alteration struct {
		name string
		edit func([]*keyvalue.KeyValue)
	}
	for _, trial := range []alteration{
		{"missing loader", func(rows []*keyvalue.KeyValue) { rows[mySQLHistoryLoader] = nil }},
		{"adoption was rewritten", func(rows []*keyvalue.KeyValue) { rows[mySQLHistoryAdopted].Version++ }},
		{"adoption committed with dormant receipt", func(rows []*keyvalue.KeyValue) {
			rows[mySQLHistoryAdopted].ModRevision = rows[mySQLHistoryDormant].ModRevision
		}},
		{"verification after committed fence", func(rows []*keyvalue.KeyValue) {
			rows[mySQLHistoryReceipt].ModRevision = fenceRevision
		}},
		{"wrong scoped data key", func(rows []*keyvalue.KeyValue) { rows[mySQLHistoryAdopted].Key += "-foreign" }},
	} {
		t.Run(trial.name, func(t *testing.T) {
			var edited []*keyvalue.KeyValue
			for _, row := range values {
				copy := *row
				edited = append(edited, &copy)
			}
			trial.edit(edited)
			if _, err := mySQLFenceHistoryGuards(keys, edited, store.revision, fenceRevision); err == nil {
				t.Fatal("foreign history could be delivered as committed fence evidence")
			}
		})
	}
	substituted := proto.CloneOf(handoff[3])
	substituted.GetTransferred().TargetInode++
	values[mySQLHistoryAdopted].Value = encodeMySQLFenceHistoryObservation(
		t,
		executionplan.MySQLTransferred,
		substituted,
	)
	if _, err := openMySQLFenceHandoffHistory(keys, values, store.revision, authority); err == nil {
		t.Fatal("post-verification history changed the adopted inode")
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: keys[mySQLHistoryAdopted], Value: values[mySQLHistoryAdopted].Value,
	}}})
	if err := repository.ConfirmGrantReplay(ctx, guards); err == nil {
		t.Fatal("stale candidate read could be delivered after its adopted row changed")
	}
}

func mySQLFenceHandoffHistoryFixture(
	now time.Time,
) (mySQLHandoffAuthority, []*agentpb.BackingChangeMySQLHandoffObservation) {
	bootID, loaderID := strings.Repeat("a", 64), strings.Repeat("b", 64)
	dockerVolume := "gp-mysql-green-restore-data"
	plan := change.Plan{CandidateVolume: ids.New(ids.KindVolume)}
	catalog, log, tree := bytes.Repeat([]byte{0xcd}, 32), bytes.Repeat([]byte{0x3e}, 32), bytes.Repeat([]byte{0xb3}, 32)
	const uuid = "11111111-2222-3333-4444-555555555555"
	authority := mySQLHandoffAuthority{boot: &agentpb.BackingChangeCandidateLaunch{ContainerId: bootID,
		Engine: &agentpb.BackingChangeCandidateLaunch_Mysql{
			Mysql: &agentpb.BackingChangeMySQLLaunch{DataVolume: dockerVolume},
		}},
		loader: executionplan.MySQLLoaderObservation{HelperID: loaderID, ServerUUID: uuid,
			StartedAtUnixNano: now.Add(-time.Minute).UnixNano()}, catalog: hex.EncodeToString(catalog), plan: plan,
		at: now, deadline: now.Add(time.Minute)}
	shutdown := &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_ShutdownIntent{
			ShutdownIntent: &agentpb.BackingChangeMySQLShutdownIntent{
				CandidateId:      bootID,
				LoaderId:         loaderID,
				CatalogSha256:    catalog,
				SourceVolume:     dockerVolume,
				SourceMountpoint: "/var/lib/docker/volumes/" + dockerVolume + "/_data",
				SourceVolumeCreatedAt: now.Format(
					time.RFC3339Nano,
				),
				SourceDevice:    7,
				SourceInode:     27,
				SourceUid:       999,
				SourceGid:       999,
				SourceMode:      0o750,
				LogPrefixSize:   50,
				LogPrefixSha256: log,
			}},
	}
	stop := &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_CleanStop{
			CleanStop: &agentpb.BackingChangeMySQLCleanStop{
				FinishedAtUnixNano: now.Add(-time.Second).UnixNano(),
				ShutdownLogSha256:  log,
			}},
	}
	intent := &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_TransferIntent{
			TransferIntent: &agentpb.BackingChangeMySQLTransferIntent{Device: 7, Inode: 29}},
	}
	transferred := &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_Transferred{
			Transferred: &agentpb.BackingChangeMySQLTransferred{
				DockerVolume: executionplan.MySQLCandidateManagedVolume(plan),
				ServerUuid:   uuid,
				TreeSha256:   tree,
				Bytes:        4096,
				Entries:      5,
				TargetDevice: 7,
				TargetInode:  29,
			}},
	}
	return authority, []*agentpb.BackingChangeMySQLHandoffObservation{shutdown, stop, intent, transferred}
}

func encodeMySQLFenceHistoryObservation(t *testing.T, stage agentpb.BackingChangeMySQLHandoffStage,
	observed *agentpb.BackingChangeMySQLHandoffObservation,
) []byte {
	t.Helper()
	proof, err := executionplan.MySQLHandoffEvidence(stage, observed)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
