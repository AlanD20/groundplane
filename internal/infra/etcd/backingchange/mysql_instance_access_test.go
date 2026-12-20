package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLPrivateAccessBindsRunningCandidateAndArchive(t *testing.T) {
	start := time.Date(2026, 12, 7, 18, 0, 0, 0, time.UTC)
	at := start.Add(time.Minute)
	observation, candidate := mySQLPrivateAccessFixture(start, at)
	if !candidate.matches(observation, at) {
		t.Fatal("original private MySQL observation was rejected")
	}
	for name, mutate := range map[string]func(*MySQLInstanceAccessObservation){
		"foreign container": func(observed *MySQLInstanceAccessObservation) { observed.ContainerID = strings.Repeat("8", 64) },
		"restarted server":  func(observed *MySQLInstanceAccessObservation) { observed.StartedAt = start.Add(time.Second) },
		"wrong UUID": func(observed *MySQLInstanceAccessObservation) {
			observed.ServerUUID = "afc45611-3f3d-41a2-94de-fb8f91b2d8e7"
		},
		"wrong network": func(observed *MySQLInstanceAccessObservation) { observed.PrivateNetworkID = strings.Repeat("9", 64) },
		"wrong volume":  func(observed *MySQLInstanceAccessObservation) { observed.DataVolume = "serving-data" },
		"wrong image": func(observed *MySQLInstanceAccessObservation) {
			observed.LocalImageID = "sha256:" + strings.Repeat("a", 64)
		},
		"wrong catalog":   func(observed *MySQLInstanceAccessObservation) { observed.CatalogSHA256 = strings.Repeat("e", 64) },
		"loader changed":  func(observed *MySQLInstanceAccessObservation) { observed.LoaderID = strings.Repeat("c", 64) },
		"archive inode":   func(observed *MySQLInstanceAccessObservation) { observed.DataInode = candidate.loader.StageInode },
		"future evidence": func(observed *MySQLInstanceAccessObservation) { observed.ObservedAt = at.Add(time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			foreign := observation
			mutate(&foreign)
			if candidate.matches(foreign, at) {
				t.Fatal("changed incarnation could receive current access")
			}
		})
	}
	candidate.artifact.Archive.Format = agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1
	if candidate.matches(observation, at) {
		t.Fatal("non-MySQL recovery point could receive current MySQL access")
	}
}

func mySQLPrivateAccessFixture(start, at time.Time) (MySQLInstanceAccessObservation, mySQLInstanceAccessCandidate) {
	observation := MySQLInstanceAccessObservation{
		ContainerID: strings.Repeat("1", 64), PrivateNetworkID: strings.Repeat("2", 64), DataVolume: "isolated-data",
		LocalImageID: "sha256:" + strings.Repeat("03", 32), ServerUUID: "afc45611-3f3d-41a2-94de-fb8f91b2d8e6",
		ServerVersion: "8.4.11", LoaderID: strings.Repeat("4", 64), CatalogSHA256: strings.Repeat("05", 32),
		StartedAt: start, ObservedAt: at.Add(-time.Second), DataDevice: 17, DataInode: 43,
	}
	launch := &agentpb.BackingChangeCandidateLaunch{
		ContainerId: observation.ContainerID,
		Engine: &agentpb.BackingChangeCandidateLaunch_Mysql{
			Mysql: &agentpb.BackingChangeMySQLLaunch{
				NetworkId:  observation.PrivateNetworkID,
				DataVolume: observation.DataVolume,
			},
		},
	}
	loader := executionplan.MySQLLoaderObservation{
		ContainerID:       observation.ContainerID,
		StartedAtUnixNano: start.UnixNano(),
		ServerUUID:        observation.ServerUUID,
		ServerVersion:     observation.ServerVersion,
		HelperID:          observation.LoaderID,
		StageDevice:       observation.DataDevice,
		StageInode:        81,
	}
	archive := &agentpb.BackupInstanceArchiveEvidence{
		Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
		CatalogInventorySha256: []byte(strings.Repeat("\x05", 32)),
	}
	artifact := &agentpb.BackupInstanceRestoreArtifact{Archive: archive}
	runtime := &agentpb.BackingInstanceRuntime{LocalImageIdSha256: []byte(strings.Repeat("\x03", 32))}
	return observation, mySQLInstanceAccessCandidate{
		launch:   launch,
		loader:   loader,
		artifact: artifact,
		runtime:  runtime,
	}
}

func TestMySQLPrivateAccessProofPinsCohortAndOnlyReplaysOriginal(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	factsKey := CandidateLaunchKey(ref.WorkID) + "/fixture-credential-generation"
	loaderRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: factsKey, Value: []byte("first generation"),
	}}})
	at := now.Add(time.Minute)
	observation, candidate := mySQLPrivateAccessFixture(now, at)
	basis := mySQLInstanceAccessBasis{Attempt: ref, ProcessGeneration: [16]byte{1}, GrantRevision: loaderRevision - 2,
		LaunchRevision: loaderRevision - 1, LoaderRevision: loaderRevision, RuntimeInput: testInput("8"),
		Artifact: testInput("b"), Consumers: testInput("a"), Deadline: at.Add(time.Minute * 5)}
	access := MySQLInstanceAccess{
		basis:       basis,
		candidate:   candidate,
		Consumers:   make([]backupplanning.InstanceRestoreConsumer, 2),
		Credentials: make([]PostgresCandidateCredential, 1),
		Conditions:  []keyvalue.Condition{{Key: factsKey, ModRevision: loaderRevision}},
	}
	proof := MySQLInstanceAccessProof{
		Consumers:           basis.Consumers,
		Review:              testInput("c"),
		ConsumerCount:       2,
		CredentialsVerified: 1,
		CertificateSHA256:   [32]byte{1},
	}
	request := MySQLInstanceAccessRequest{Observation: observation, ExpectedReview: proof.Review}
	key := mysqlInstanceAccessProofKey(ref.WorkID)
	later := at.Add(time.Minute)
	if _, err := prepareMySQLInstanceAccessProof(access, nil, key, store.revision, request, &proof, later); err == nil {
		t.Fatal("stale observation admitted its first proof")
	}
	wrong := proof
	wrong.CredentialsVerified++
	if _, err := prepareMySQLInstanceAccessProof(access, nil, key, store.revision, request, &wrong, at); err == nil {
		t.Fatal("incorrect credential count admitted its first proof")
	}
	first, err := prepareMySQLInstanceAccessProof(access, nil, key, store.revision, request, &proof, at)
	if err != nil || len(first.Change.Mutations) != 1 || first.ReplayRevision != 0 {
		t.Fatalf("first exact proof was not prepared: %+v %v", first, err)
	}
	rotated := &mvccStore{revision: store.revision, records: maps.Clone(store.records)}
	rotated.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: factsKey, Value: []byte("rotated generation"),
	}}})
	if result, err := rotated.Transact(ctx, first.Change.Conditions, first.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("credential drift did not defeat the proof publication: %+v %v", result, err)
	}
	committed := store.commit(t, first.Change)
	markFixtureFirstVersion(store, key)
	if _, err := repository.PrepareMySQLInstanceAccess(ctx, ref, committed, request, later); err == nil ||
		!strings.Contains(err.Error(), "closed after reconciliation") {
		t.Fatalf("credential access did not close at proof publication: %v", err)
	}
	row := store.at(key, committed)
	historicalAt := basis.Deadline.Add(time.Minute)
	saved, err := openMySQLInstanceAccessProof(row, key, committed, basis, candidate, 2, 1, historicalAt)
	if err != nil {
		t.Fatalf("later native stages lost the committed private observation: %v", err)
	}
	staleCohort := basis
	staleCohort.Consumers = testInput("d")
	if _, err := openMySQLInstanceAccessProof(row, key, committed, staleCohort, candidate, 2, 1, historicalAt); err == nil {
		t.Fatal("later stages reopened proof against a different consumer cohort")
	}
	shutdown := &agentpb.BackingChangeMySQLShutdownIntent{CandidateId: observation.ContainerID,
		SourceVolume: observation.DataVolume, SourceDevice: observation.DataDevice, SourceInode: observation.DataInode}
	history := retainedMySQLFenceHistory{Shutdown: shutdown}
	if !matchesMySQLCommittedAccessHandoff(saved, committed, history, committed+1) {
		t.Fatal("the exact committed access proof did not authorize its shutdown history")
	}
	if matchesMySQLCommittedAccessHandoff(saved, committed, history, committed) {
		t.Fatal("a shutdown committed before the access proof was reopened")
	}
	shutdown.SourceInode++
	if matchesMySQLCommittedAccessHandoff(saved, committed, history, committed+1) {
		t.Fatal("the access proof was reused after substitution of the shutdown inode")
	}
	for _, read := range []struct {
		input MySQLInstanceAccessRequest
		proof *MySQLInstanceAccessProof
	}{{request, &proof}, {MySQLInstanceAccessRequest{}, nil}} {
		replayed, err := prepareMySQLInstanceAccessProof(access, row, key, committed, read.input, read.proof, later)
		if err != nil || replayed.ReplayRevision != committed || replayed.Observation == nil ||
			*replayed.Observation != proof || len(replayed.Change.Mutations) != 0 {
			t.Fatalf("replay did not preserve the first reconciliation: %+v %v", replayed, err)
		}
	}
	foreign := access
	foreign.basis.ProcessGeneration[0]++
	if _, err := prepareMySQLInstanceAccessProof(foreign, row, key, committed, MySQLInstanceAccessRequest{}, nil, later); err == nil {
		t.Fatal("another process reopened the private reconciliation")
	}
	request.Observation.ObservedAt = at
	if _, err := prepareMySQLInstanceAccessProof(access, row, key, committed, request, &proof, later); err == nil {
		t.Fatal("a different report replaced the original observation")
	}
}

func TestMySQLEmptyCohortAllowsProofAbsenceOnly(t *testing.T) {
	store, _, ref, now := nativeCutoverFixture(t)
	access := MySQLInstanceAccess{basis: mySQLInstanceAccessBasis{Attempt: ref, LoaderRevision: store.revision}}
	key := mysqlInstanceAccessProofKey(ref.WorkID)
	read, err := prepareMySQLInstanceAccessProof(
		access,
		nil,
		key,
		store.revision,
		MySQLInstanceAccessRequest{},
		nil,
		now,
	)
	if err != nil || read.Observation != nil || read.ReplayRevision != 0 || len(read.Change.Mutations) != 0 ||
		len(read.Change.Conditions) != 1 || read.Change.Conditions[0] != (keyvalue.Condition{Key: key}) {
		t.Fatalf("empty reviewed cohort did not return exact proof absence: %+v %v", read, err)
	}
	if _, err := prepareMySQLInstanceAccessProof(access, nil, key, store.revision, MySQLInstanceAccessRequest{}, &MySQLInstanceAccessProof{}, now); err == nil {
		t.Fatal("empty cohort was allowed to create a reconciliation record")
	}
	raw, err := encode(mysqlInstanceAccessProofKind, storedMySQLInstanceAccessProof{Basis: access.basis})
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
	)
	markFixtureFirstVersion(store, key)
	if _, err := prepareMySQLInstanceAccessProof(access, store.at(key, revision), key, revision, MySQLInstanceAccessRequest{}, nil, now); err == nil {
		t.Fatal("empty cohort accepted a reconciliation record during lookup")
	}
}

func TestMySQLPrivateAccessShutdownRacesInvalidateDelivery(t *testing.T) {
	store, _, ref, _ := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	guard, err := repository.requireMySQLInstanceAccessBeforeShutdown(t.Context(), ref.WorkID, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: mysqlHandoffKey(ref.WorkID, executionplan.MySQLShutdownIntent), Value: []byte("shutdown has a writer")}}})
	result, err := store.Transact(t.Context(), []keyvalue.Condition{guard}, nil)
	if err != nil || result.Succeeded {
		t.Fatalf("shutdown did not invalidate compare before credential delivery: %v", err)
	}
	if _, err := repository.requireMySQLInstanceAccessBeforeShutdown(t.Context(), ref.WorkID, store.revision); err == nil {
		t.Fatal("current read authorized access after shutdown intent")
	}
}
