package backingchange

import (
	"bytes"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLHandoffChainFencesExactStoppedSourceAndAdoptedInode(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	bootID, loaderID := strings.Repeat("a", 64), strings.Repeat("b", 64)
	dockerVolume := "gp-mysql-green-" + strings.ToLower(ref.AttemptID) + "-data"
	plan := backingchange.Plan{CandidateVolume: ids.New(ids.KindVolume)}
	catalog, log, tree := bytes.Repeat([]byte{0xcd}, 32), bytes.Repeat([]byte{0x3e}, 32), bytes.Repeat([]byte{0xb3}, 32)
	uuid := "11111111-2222-3333-4444-555555555555"
	authority := mySQLHandoffAuthority{boot: &agentpb.BackingChangeCandidateLaunch{ContainerId: bootID,
		Engine: &agentpb.BackingChangeCandidateLaunch_Mysql{
			Mysql: &agentpb.BackingChangeMySQLLaunch{DataVolume: dockerVolume},
		}},
		loader: executionplan.MySQLLoaderObservation{HelperID: loaderID, ServerUUID: uuid,
			StartedAtUnixNano: now.Add(-time.Minute).UnixNano()}, catalog: hex.EncodeToString(catalog), plan: plan,
		at: now, deadline: now.Add(time.Minute)}
	loaderKey := mysqlLoaderKey(ref.WorkID)
	loaderRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: loaderKey, Value: []byte("durable loader"),
	}}})
	loaderGuard := keyvalue.Condition{Key: loaderKey, ModRevision: loaderRevision}
	prepare := func(stage agentpb.BackingChangeMySQLHandoffStage, proof *agentpb.BackingChangeMySQLHandoffObservation) (PreparedCandidateCheckpoint[string], error) {
		return repository.prepareMySQLHandoffChain(ctx, ref.WorkID, store.revision, loaderRevision,
			workqueue.Change{Conditions: []keyvalue.Condition{loaderGuard}}, stage, proof, authority)
	}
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
	if _, err := prepare(executionplan.MySQLCleanStop, stop); err == nil {
		t.Fatal("clean stop entered the ledger before its durable shutdown intent")
	}
	changed := proto.CloneOf(shutdown)
	changed.GetShutdownIntent().LoaderId = strings.Repeat("f", 64)
	if _, err := prepare(executionplan.MySQLShutdownIntent, changed); err == nil {
		t.Fatal("intent substituted the verified loader")
	}
	authority.access = &MySQLInstanceAccessObservation{DataDevice: 7, DataInode: 27}
	changed = proto.CloneOf(shutdown)
	changed.GetShutdownIntent().SourceInode++
	if _, err := prepare(executionplan.MySQLShutdownIntent, changed); err == nil {
		t.Fatal("shutdown changed the reconciled candidate's data inode")
	}
	authority.access = nil
	lastRevision := loaderRevision
	guards := []keyvalue.Condition{loaderGuard}
	for idx, proof := range []*agentpb.BackingChangeMySQLHandoffObservation{shutdown, stop, intent, transferred} {
		stage := executionplan.MySQLShutdownIntent + agentpb.BackingChangeMySQLHandoffStage(idx)
		if stage == executionplan.MySQLTransferIntent {
			alias := proto.CloneOf(intent)
			alias.GetTransferIntent().Inode = shutdown.GetShutdownIntent().SourceInode
			if _, err := prepare(stage, alias); err == nil {
				t.Fatal("transfer admitted an alias of the stopped source inode")
			}
		}
		if stage == executionplan.MySQLTransferred {
			forged := proto.CloneOf(proof)
			forged.GetTransferred().TargetInode++
			if _, err := prepare(stage, forged); err == nil {
				t.Fatal("transfer accepted a different destination inode")
			}
		}
		first, err := prepare(stage, proof)
		if err != nil {
			t.Fatal(err)
		}
		lastRevision = store.commit(t, first.Change)
		guards = append(guards, keyvalue.Condition{Key: mysqlHandoffKey(ref.WorkID, stage), ModRevision: lastRevision})
	}
	read, err := prepare(executionplan.MySQLTransferred, nil)
	if err != nil || len(read.Change.Mutations) != 0 || read.ReplayRevision != lastRevision ||
		!slices.Equal(read.Change.Conditions, guards) {
		t.Fatalf("replay did not preserve the exact four-step chain: %+v %v", read, err)
	}
	original, err := executionplan.OpenMySQLHandoffEvidence(executionplan.MySQLTransferred, *read.Observation)
	if err != nil || !proto.Equal(original, transferred) {
		t.Fatal("replay did not preserve the byte-identical transfer proof")
	}
	changed = proto.CloneOf(transferred)
	changed.GetTransferred().TreeSha256[0] ^= 0xff
	if _, err := prepare(executionplan.MySQLTransferred, changed); err == nil {
		t.Fatal("record replay replaced the first content proof")
	}
}
