package backingchange

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLFinalDataReceiptIsImmutableAndNativeReplayIsReadOnly(t *testing.T) {
	store, _, ref, now := nativeCutoverFixtureWithPublication(
		t,
		func(_ time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			plan.Mode, plan.EndpointEpoch, plan.Maintenance = change.Direct, 0, true
			var err error
			plan.Consumers, err = InstanceConsumerReference(plan.Consumers.ID, nil)
			if err != nil {
				t.Fatal(err)
			}
			return nil
		},
	)
	ctx := t.Context()
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	state, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	plan := state.state.Plan
	request := mySQLFinalDataRequestFixture(plan)
	generation, err := request.Observation.Candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	for sequence := uint64(1); sequence <= 2; sequence++ {
		grant, err := repository.PrepareGrant(ctx, ref, store.revision, sequence, now)
		if err != nil {
			t.Fatal(err)
		}
		revision := store.commit(t, grant.Change)
		observed := generation
		if sequence == 2 {
			observed = grant.Effect.Target
		}
		receipt := change.Receipt{Effect: grant.Effect, Proof: testInput("b"), Observed: observed}
		prepared, err := repository.PrepareReceipt(
			ctx,
			ref,
			store.revision,
			Report{Receipt: receipt, GrantRevision: revision},
			now,
		)
		if err != nil {
			t.Fatal(err)
		}
		store.commit(t, prepared.Change)
		request.FenceProof = receipt.Proof
	}
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 3, now)
	if err != nil {
		t.Fatal(err)
	}
	request.GrantRevision, request.ObservedAt = store.commit(t, grant.Change), now.Add(time.Second)
	prepared, err := repository.prepareMySQLFinalDataWitness(
		ctx,
		ref,
		store.revision,
		request,
		PreparedInstanceGrant{PreparedGrant: PreparedGrant{
			Effect: grant.Effect, ReplayRevision: request.GrantRevision,
		}},
		request.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	recorded := store.commit(t, prepared.Change)
	replay, err := repository.PrepareMySQLFinalDataReceipt(ctx, ref, store.revision, request, request.ObservedAt)
	if err != nil || len(replay.Change.Mutations) != 0 || replay.Receipt != prepared.Receipt ||
		replay.ReplayRevision != recorded ||
		!slices.Contains(
			replay.Change.Conditions,
			keyvalue.Condition{Key: mysqlFinalDataKey(ref.WorkID), ModRevision: recorded},
		) {
		t.Fatalf("exact replay was not read-only or lost its native witness guard: %v", err)
	}
	for _, edit := range []func(*MySQLFinalDataRequest){
		func(value *MySQLFinalDataRequest) { value.Observation.TreeSHA256[0] ^= 0xff },
		func(value *MySQLFinalDataRequest) { value.ObservedAt = value.ObservedAt.Add(time.Nanosecond) },
		func(value *MySQLFinalDataRequest) { value.GrantRevision-- },
		func(value *MySQLFinalDataRequest) { value.FenceProof = testInput("c") },
	} {
		mismatch := request
		edit(&mismatch)
		result, err := repository.PrepareMySQLFinalDataReceipt(ctx, ref, store.revision, mismatch, request.ObservedAt)
		if err == nil || len(result.Change.Mutations) != 0 {
			t.Fatal("changed replay produced a new MySQL final-data checkpoint")
		}
	}
	key := mysqlFinalDataKey(ref.WorkID)
	saved := store.records[key][0].Value
	store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: saved}}},
	)
	if _, err := repository.PrepareMySQLFinalDataReceipt(ctx, ref, store.revision, request, request.ObservedAt); err == nil {
		t.Fatal("a rewritten witness could replay the old native receipt")
	}
}

func TestMySQLFinalDataObservationIsBoundToAdoptedStorageAndFence(t *testing.T) {
	plan := change.Plan{CandidateInput: testInput("e"), CandidateVolume: ids.New(ids.KindVolume)}
	request := mySQLFinalDataRequestFixture(plan)
	proof := request.Observation
	adopted := &agentpb.BackingChangeMySQLTransferred{
		DockerVolume: proof.Candidate.DataDockerName, ServerUuid: proof.Storage.ServerUUID, TreeSha256: proof.TreeSHA256[:],
		Bytes: proof.Bytes, Entries: proof.Entries, TargetDevice: proof.Storage.Device, TargetInode: proof.Storage.Inode,
	}
	candidate := MySQLFenceCandidateAuthority{Dormant: proof.Candidate, Adopted: adopted}
	fence := &agentpb.BackingChangeMySQLFenceReport{Proof: &agentpb.BackingChangeMySQLFenceReport_Absence{
		Absence: &agentpb.BackingChangeMySQLFenceAbsence{ConsumerDockerId: proof.ConsumerDockerID},
	}}
	archive := &agentpb.BackupInstanceArchiveEvidence{
		Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
		CatalogInventorySha256: proof.CatalogSHA256[:],
	}
	if err := validateMySQLFinalDataObservation(request, candidate, fence, archive); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*executionplan.MySQLFinalDataObservation){
		func(value *executionplan.MySQLFinalDataObservation) { value.Storage.Inode++ },
		func(value *executionplan.MySQLFinalDataObservation) {
			value.Storage.ServerUUID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
		},
		func(value *executionplan.MySQLFinalDataObservation) { value.TreeSHA256[0] ^= 0xff },
		func(value *executionplan.MySQLFinalDataObservation) { value.CatalogSHA256[0] ^= 0xff },
		func(value *executionplan.MySQLFinalDataObservation) { value.ConsumerDockerID = strings.Repeat("a", 64) },
	} {
		request.Observation = proof
		edit(&request.Observation)
		if err := validateMySQLFinalDataObservation(request, candidate, fence, archive); err == nil {
			t.Fatal("changed evidence matched the committed candidate and predecessor fence")
		}
	}
}

func mySQLFinalDataRequestFixture(plan change.Plan) MySQLFinalDataRequest {
	observation := executionplan.MySQLFinalDataObservation{
		Candidate: executionplan.DormantBackingCandidate{
			Input: plan.CandidateInput, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("1", 64),
			LocalImageID: "sha256:" + strings.Repeat(
				"2",
				64,
			), ConfigSHA256: sha256.Sum256([]byte("dormant candidate configuration")),
			DataVolumeID: plan.CandidateVolume, DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume), DataDevice: 5, DataInode: 11,
		},
		ConsumerDockerID: strings.Repeat("3", 64),
		Storage: change.MySQLFenceStorage{
			Device:     5,
			Inode:      11,
			ServerUUID: "11111111-2222-3333-4444-555555555555",
		},
		TreeSHA256: sha256.Sum256(
			[]byte("adopted MySQL data"),
		), CatalogSHA256: sha256.Sum256([]byte("backed-up MySQL catalog")),
		Bytes: 120, Entries: 8,
	}
	request := MySQLFinalDataRequest{Observation: observation}
	if plan.RestoreArtifact != nil {
		request.Artifact = *plan.RestoreArtifact
	}
	return request
}
