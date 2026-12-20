package backingchange

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLRetentionRetiresSourceOnlyAfterExactDormantReceipt(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, _ := nativeCutoverFixture(t)
	runtime, candidate := mySQLRetentionCandidateFixture(t, ref)
	artifactRef := testInput("b")
	state := storedState{Attempt: &ref, WorkID: ref.WorkID, Plan: change.Plan{Mode: change.Direct,
		Operation: change.RestoreInstance, CandidateVolume: candidate.DataVolumeID, CandidateInput: candidate.Input,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		), RestoreArtifact: &artifactRef}, Cutover: change.Cutover{Plan: testInput("c")}}
	generation, err := candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	effect := change.Effect{Step: change.VerifyCandidate, Sequence: 1}
	receipt := change.Receipt{Effect: effect, Observed: generation, Proof: generation.Runtime}
	state.Cutover.Receipts = []change.Receipt{receipt}
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		state.Plan.RecoveryPoint,
	)
	if err != nil {
		t.Fatal(err)
	}
	indexKey, grantKey := instanceRestoreSourceIndexKey(digest), GrantKey(ref.WorkID, 1)
	evidence := backupobject.Evidence{
		SourceSizeBytes: 120,
		StoredSizeBytes: 123,
		SourceSHA256:    [32]byte{1},
		StoredSHA256:    [32]byte{2},
	}
	artifact := &agentpb.BackupInstanceRestoreArtifact{
		PointId: state.Plan.RecoveryPoint,
		ExpectedEvidence: &agentpb.BackupArtifactEvidence{
			SourceSizeBytes: evidence.SourceSizeBytes, StoredSizeBytes: evidence.StoredSizeBytes,
			SourceSha256: evidence.SourceSHA256[:], StoredSha256: evidence.StoredSHA256[:],
		},
	}
	grantBytes, err := encode(grantKind, storedGrant{Attempt: ref, Effect: effect})
	if err != nil {
		t.Fatal(err)
	}
	index, err := encode(
		instanceRestoreSourceIndexKind,
		instanceRestoreSourceIndex{Attempt: ref, Plan: state.Cutover.Plan,
			Artifact: artifactRef, PointID: state.Plan.RecoveryPoint, Evidence: evidence},
	)
	if err != nil {
		t.Fatal(err)
	}
	grantRev := store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: grantKey, Value: grantBytes},
			{Type: keyvalue.MutationPut, Key: indexKey, Value: index}}},
	)
	for _, key := range []string{grantKey, indexKey} {
		markFixtureFirstVersion(store, key)
	}
	observation, err := json.Marshal(candidate)
	if err != nil {
		t.Fatal(err)
	}
	dormant := mysqlDormantKey(ref.WorkID)
	putRollbackJoined(t, store, dormant, observation)
	markFixtureFirstVersion(store, dormant)
	native, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: grantRev}},
	)
	if err != nil {
		t.Fatal(err)
	}
	nativeKey := ReceiptKey(ref.WorkID, 1)
	putRollbackJoined(t, store, nativeKey, native)
	markFixtureFirstVersion(store, nativeKey)
	terminalState := store.revision + 1
	prepare := func() (workqueue.Change, error) {
		_, _, retirement, err := repository.prepareMySQLRestoreSourceRetirement(
			ctx,
			store.revision,
			state,
			terminalState,
			store.at(grantKey, store.revision),
			runtime,
			artifact,
		)
		return retirement, err
	}
	source, err := prepare()
	if err != nil || len(source.Mutations) != 1 || source.Mutations[0].Type != keyvalue.MutationDelete ||
		source.Mutations[0].Key != indexKey {
		t.Fatalf("exact dormant restore source could not retire its index: %+v %v", source, err)
	}
	artifact.ExpectedEvidence = &agentpb.BackupArtifactEvidence{StoredSizeBytes: evidence.StoredSizeBytes + 1}
	if _, err := prepare(); err == nil {
		t.Fatal("foreign Recovery Point object evidence allowed source collection")
	}
	altered := candidate
	altered.DataInode++
	encoded, err := json.Marshal(altered)
	if err != nil {
		t.Fatal(err)
	}
	putRollbackJoined(t, store, dormant, encoded)
	if result, err := store.Transact(ctx, source.Conditions, source.Mutations); err != nil || result.Succeeded {
		t.Fatalf("a replacement dormant inode raced source index collection: %+v %v", result, err)
	}
}

func TestMySQLHistoryCollectionKeepsObservedPredecessorStorage(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, _ := nativeCutoverFixture(t)
	_, candidate := mySQLRetentionCandidateFixture(t, ref)
	priorVolume := change.RetainedPredecessorVolume{ID: ids.New(ids.KindVolume), Key: "previous-data"}
	plan := change.Plan{
		BackingProject:  ids.New(ids.KindProject),
		Environment:     ids.New(ids.KindEnvironment),
		Service:         ids.New(ids.KindService),
		CandidateVolume: candidate.DataVolumeID,
		PriorVolume:     priorVolume.ID,
	}
	state := storedState{
		Attempt: &ref,
		WorkID:  ref.WorkID,
		Plan:    plan,
		Cutover: change.Cutover{Plan: testInput("c"), Receipts: make([]change.Receipt, 6)},
	}
	state.Cutover.Receipts[1].Proof, state.Cutover.Receipts[5].Proof = testInput("d"), testInput("e")
	prior := executionplan.BackingInstancePriorProof{
		Absence: &change.DirectPredecessorAbsence{ProjectID: plan.BackingProject,
			EnvironmentID: plan.Environment, ServiceID: plan.Service, RetainedVolume: &priorVolume, ConsumerNetworkID: ids.New(ids.KindNetwork)},
	}
	fence := MySQLFenceReceiptRequest{
		Absence: &change.MySQLFenceAbsence{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment,
			ServiceID: plan.Service, ConsumerNetworkID: prior.Absence.ConsumerNetworkID, ConsumerDockerID: strings.Repeat("d", 64),
			DormantCandidateID: candidate.ContainerID, ObservedVolumeIDs: []string{candidate.DataVolumeID}},
	}
	prepare := func(final bool) (workqueue.Change, error) {
		return repository.prepareMySQLRetainedPhysicalHold(
			ctx,
			store.revision,
			state,
			candidate,
			prior,
			fence,
			nil,
			nil,
			final,
		)
	}
	if got, err := prepare(true); err != nil || len(got.Conditions) != 0 || len(got.Mutations) != 0 {
		t.Fatalf(
			"positive absence with no old storage should allow history collection without a new hold: %+v %v",
			got,
			err,
		)
	}
	fence.Absence.ObservedVolumeIDs = append(fence.Absence.ObservedVolumeIDs, priorVolume.ID)
	slices.Sort(fence.Absence.ObservedVolumeIDs)
	if got, err := prepare(false); err != nil || len(got.Conditions) != 1 || len(got.Mutations) != 0 {
		t.Fatalf("attempt history batch must leave hold creation to final Work collection: %+v %v", got, err)
	}
	hold, err := prepare(true)
	if err != nil || len(hold.Mutations) != 1 || hold.Mutations[0].Type != keyvalue.MutationPut {
		t.Fatalf("final collection must preserve original storage in its own record: %+v %v", hold, err)
	}
	holdKey := mysqlRetainedPhysicalKey(plan.Environment, priorVolume.ID, ref.WorkID)
	if hold.Mutations[0].Key != holdKey ||
		strings.HasPrefix(holdKey, strings.TrimSuffix(StateKey(ref.WorkID), "state")) {
		t.Fatal("physical protection is inside the private Work history that collection removes")
	}
	committed := store.commit(t, hold)
	protected, err := decode[mysqlRetainedPhysical](
		mysqlRetainedPhysicalKind,
		store.at(holdKey, committed),
		holdKey,
		committed,
	)
	if err != nil || protected.Volume != priorVolume || protected.ServingVolume != candidate.DataVolumeID ||
		protected.Fence.Absence == nil || !slices.Contains(protected.Fence.Absence.ObservedVolumeIDs, priorVolume.ID) {
		t.Fatalf("preserved physical record lost the exact retired volume or proof: %+v %v", protected, err)
	}
	if _, err := prepare(true); err == nil {
		t.Fatal("history collection could replace an existing physical hold")
	}
}

func TestMySQLConnectedRetentionPreservesHistoricalAccessAndPhysicalCustody(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	_, candidate := mySQLRetentionCandidateFixture(t, ref)
	priorVolume := change.RetainedPredecessorVolume{ID: ids.New(ids.KindVolume), Key: "previous-data"}
	archive := testInput("b")
	credential := ids.New(ids.KindAttach)
	inputs := InstanceInputs{
		Access: []backupplanning.InstanceRestoreConsumer{{AttachID: credential, CredentialAttachID: credential}},
	}
	consumers, err := InstanceConsumerReference(testInput("c").ID, inputs.Access)
	if err != nil {
		t.Fatal(err)
	}
	plan := change.Plan{
		BackingProject:  ids.New(ids.KindProject),
		Environment:     ids.New(ids.KindEnvironment),
		Service:         ids.New(ids.KindService),
		CandidateVolume: candidate.DataVolumeID,
		PriorVolume:     priorVolume.ID,
		CandidateInput:  candidate.Input,
		RestoreArtifact: &archive,
		Consumers:       consumers,
	}
	state := storedState{
		Attempt: &ref,
		WorkID:  ref.WorkID,
		Plan:    plan,
		Cutover: change.Cutover{Plan: testInput("c"), Receipts: make([]change.Receipt, 6)},
	}
	state.Cutover.Receipts[1].Proof, state.Cutover.Receipts[5].Proof = testInput("d"), testInput("e")
	cert := [32]byte{1}
	finalData := executionplan.MySQLFinalDataObservation{Candidate: candidate, CatalogSHA256: [32]byte{2},
		Storage: change.MySQLFenceStorage{
			Device:     candidate.DataDevice,
			Inode:      candidate.DataInode,
			ServerUUID: "11111111-2222-3333-4444-555555555555",
		}}
	proof := storedMySQLInstanceAccessProof{
		Basis: mySQLInstanceAccessBasis{Attempt: ref, LoaderRevision: store.revision,
			RuntimeInput: candidate.Input, Artifact: archive, Consumers: consumers},
		Observation: MySQLInstanceAccessObservation{ServerUUID: finalData.Storage.ServerUUID,
			LocalImageID: candidate.LocalImageID, CatalogSHA256: hex.EncodeToString(finalData.CatalogSHA256[:])},
		Proof: MySQLInstanceAccessProof{
			Consumers:           consumers,
			Review:              testInput("f"),
			ConsumerCount:       1,
			CredentialsVerified: 1,
			CertificateSHA256:   cert,
		},
	}
	privateRaw, err := encode(mysqlInstanceAccessProofKind, proof)
	if err != nil {
		t.Fatal(err)
	}
	candidateKey := mysqlInstanceAccessProofKey(ref.WorkID)
	privateRevision := putRollbackJoined(t, store, candidateKey, privateRaw)
	// Historical retention needs no running Agent, live credential facts, or
	// passwords. Its approved cohort and two acknowledged proofs are durable.
	report := MySQLVerifyServingRequest{GrantRevision: privateRevision + 2, Consumers: consumers, ObservedAt: now}
	endpointRevision, fenceRevision := privateRevision+1, privateRevision+1
	access := PreparedMySQLServingAccess{
		basis: storedMySQLServingAccess{Attempt: ref, EndpointRevision: endpointRevision,
			CandidateAccess: privateRevision, Scope: report, ConsumerCount: 1, CredentialCount: 1, CertificateSHA256: cert},
	}
	// Leave room for the historical endpoint and serving grant before recording proof.
	putRollbackJoined(t, store, "endpoint-fixture", []byte("observed"))
	putRollbackJoined(t, store, "serving-grant-fixture", []byte("observed"))
	accessKey := mysqlServingAccessKey(ref.WorkID)
	access.Conditions = []keyvalue.Condition{{Key: accessKey}}
	mutation, err := access.PrepareProof(proof.Proof.Review, now)
	if err != nil {
		t.Fatal(err)
	}
	report.AccessProofRevision = store.commit(t, mutation)
	guard, err := repository.readMySQLTerminalServingAccess(
		ctx,
		ref,
		store.revision,
		endpointRevision,
		store.revision+1,
		report,
		now,
		inputs,
	)
	if err != nil {
		t.Fatal(err)
	}
	started := MySQLStartedCandidateObservation{Prepared: finalData, StartedAt: now}
	terminal := mysqlTerminalServingEvidence{Report: report, AccessGuard: guard}
	lineage, candidateGuard, err := repository.readMySQLRetainedAccessLineage(
		ctx,
		ref,
		store.revision,
		state,
		terminal,
		started,
		fenceRevision,
	)
	if err != nil || lineage.Consumers != consumers || lineage.Started != started || lineage.Access.Validate() != nil {
		t.Fatalf("the exact connected lineage did not reopen: %+v %v", lineage, err)
	}
	prior := executionplan.BackingInstancePriorProof{
		Absence: &change.DirectPredecessorAbsence{ProjectID: plan.BackingProject,
			EnvironmentID: plan.Environment, ServiceID: plan.Service, RetainedVolume: &priorVolume,
			ConsumerNetworkID: ids.New(ids.KindNetwork), ConsumerDockerID: strings.Repeat("d", 64)},
	}
	volumes := []string{candidate.DataVolumeID, priorVolume.ID}
	slices.Sort(volumes)
	fence := MySQLFenceReceiptRequest{
		Absence: &change.MySQLFenceAbsence{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment,
			ServiceID: plan.Service, ConsumerNetworkID: prior.Absence.ConsumerNetworkID, ConsumerDockerID: prior.Absence.ConsumerDockerID,
			DormantCandidateID: candidate.ContainerID, ObservedVolumeIDs: volumes, CheckedAttachIDs: []string{credential}},
	}
	prepared, err := repository.prepareMySQLRetainedPhysicalHold(ctx, store.revision, state, candidate, prior, fence,
		reviewedMySQLFenceAttachIDs(inputs.Access), &lineage, true)
	if err != nil || len(prepared.Mutations) != 1 {
		t.Fatalf("connected retained storage could not receive durable custody: %+v %v", prepared, err)
	}
	prepared.Conditions = append(prepared.Conditions, guard, candidateGuard)
	proof.Proof.CertificateSHA256 = [32]byte{2}
	substituted, err := encode(mysqlInstanceAccessProofKind, proof)
	if err != nil {
		t.Fatal(err)
	}
	changed := &mvccStore{revision: store.revision, records: maps.Clone(store.records)}
	putRollbackJoined(t, changed, candidateKey, substituted)
	if result, err := changed.Transact(ctx, prepared.Conditions, prepared.Mutations); err != nil || result.Succeeded {
		t.Fatalf("changed historical candidate proof raced retention custody: %+v %v", result, err)
	}
	changedRepository, err := NewRepository(sourceStageRevisionStore{changed})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := changedRepository.readMySQLRetainedAccessLineage(ctx, ref, changed.revision, state, terminal, started, fenceRevision); err == nil {
		t.Fatal("a substituted historical certificate reopened retention")
	}
	committed := store.commit(t, prepared)
	holdKey := mysqlRetainedPhysicalKey(plan.Environment, priorVolume.ID, ref.WorkID)
	saved, err := decode[mysqlRetainedPhysical](
		mysqlRetainedPhysicalKind,
		store.at(holdKey, committed),
		holdKey,
		committed,
	)
	if err != nil || saved.Connected == nil || *saved.Connected != lineage || saved.Volume != priorVolume ||
		!slices.Equal(saved.Fence.Absence.CheckedAttachIDs, []string{credential}) {
		t.Fatalf("final retention lost physical or consumer custody: %+v %v", saved, err)
	}
}

func mySQLRetentionCandidateFixture(
	t *testing.T,
	ref AttemptRef,
) (*agentpb.BackingInstanceRuntime, executionplan.DormantBackingCandidate) {
	t.Helper()
	toolID := "sha256:" + strings.Repeat("d", 64)
	tool, err := executionplan.EncodeBackingInstanceMySQLTool(
		mysql84protocol.RestoreToolPin{HostID: ref.Executor.HostID, LocalImageID: toolID,
			Image: mysql84protocol.ReleaseImage{
				RepositoryDigest: "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat("e", 64),
				ConfigDigest:     toolID,
				Architecture:     "amd64",
			}},
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime := &agentpb.BackingInstanceRuntime{
		ImageReference: "docker.io/library/mysql:8.4.13@sha256:" + strings.Repeat("a", 64),
		LocalImageIdSha256: bytes.Repeat(
			[]byte{0xbc},
			32,
		),
		Compose:          &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig)},
		MysqlRestoreTool: tool,
		MysqlServingRoot: &agentpb.BackingInstanceMySQLServingRoot{
			EntryId: ids.New(ids.KindEnvEntry), GenerationId: ids.New(ids.KindConfig),
			EncryptedGeneration: &agentpb.RevisionDigest{ModRevision: 7, Sha256: bytes.Repeat([]byte{0xac}, 32)},
		},
	}
	volume := ids.New(ids.KindVolume)
	candidate := executionplan.DormantBackingCandidate{
		Input:      testInput("a"),
		ArtifactID: runtime.GetCompose().GetArtifactId(),
		ContainerID: strings.Repeat(
			"3",
			64,
		),
		LocalImageID:   "sha256:" + strings.Repeat("bc", 32),
		ConfigSHA256:   [32]byte{1},
		DataVolumeID:   volume,
		DataDockerName: executionplan.MySQLCandidateManagedVolume(change.Plan{CandidateVolume: volume}),
		DataDevice:     5,
		DataInode:      15,
	}
	return runtime, candidate
}
