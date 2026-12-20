package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func assertManagedPostgresStorageRetirementExchange(
	t *testing.T,
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	original, replacement workexecution.Identity,
	now time.Time,
) {
	t.Helper()
	var empty backingchange.PostgresStorageIdentity
	storage := backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}
	lookup, err := EncodeInterruptedManagedPostgresStorageRetirementRequest(scope, 12, 13, 0, empty, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	absent, err := EncodeInterruptedManagedPostgresStorageRetirementAck(lookup, 0, empty)
	if err != nil {
		t.Fatal(err)
	}
	if revision, found, err := OpenInterruptedManagedPostgresStorageRetirementAck(absent, lookup, replacement); err != nil ||
		revision != 0 ||
		found != empty {
		t.Fatalf("empty custody lookup granted authority: %d %+v %v", revision, found, err)
	}
	if _, err := EncodeInterruptedManagedPostgresStorageRetirementAck(lookup, 0, storage); err == nil {
		t.Fatal("empty custody reply accepted an inode without a revision")
	}
	// A later replacement's cleanup grant can follow existing custody.
	replay, err := EncodeInterruptedManagedPostgresStorageRetirementAck(lookup, 14, storage)
	if err != nil {
		t.Fatal(err)
	}
	if revision, found, err := OpenInterruptedManagedPostgresStorageRetirementAck(replay, lookup, replacement); err != nil ||
		revision != 14 ||
		found != storage {
		t.Fatalf("lookup lost earlier custody: %d %+v %v", revision, found, err)
	}
	if _, _, err := OpenInterruptedManagedPostgresStorageRetirementAck(replay, lookup, original); err == nil {
		t.Fatal("old executor could reuse replacement custody")
	}
	observed, err := EncodeInterruptedManagedPostgresStorageRetirementRequest(scope, 12, 13, 0, storage, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenInterruptedManagedPostgresStorageRetirementAck(replay, observed, replacement); err == nil {
		t.Fatal("lookup reply acknowledged a different request")
	}
	if _, err := EncodeInterruptedManagedPostgresStorageRetirementAck(observed, 0, empty); err == nil {
		t.Fatal("positive observation accepted an absent response")
	}
	wrong := storage
	wrong.Inode++
	if _, err := EncodeInterruptedManagedPostgresStorageRetirementAck(observed, 16, wrong); err == nil {
		t.Fatal("positive observation accepted custody of another inode")
	}
	placed, err := EncodeInterruptedManagedPostgresStorageRetirementRequest(scope, 12, 13, 14, storage, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeInterruptedManagedPostgresStorageRetirementAck(placed, 14, storage); err == nil {
		t.Fatal("placement revision was accepted as storage custody")
	}
	placedAck, err := EncodeInterruptedManagedPostgresStorageRetirementAck(placed, 16, storage)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenInterruptedManagedPostgresStorageRetirementAck(placedAck, observed, replacement); err == nil {
		t.Fatal("a placed retirement acknowledgment matched an unplaced request")
	}
}

func TestInterruptedPostgresCandidateCleanupWireBindsReplacementAndReadback(t *testing.T) {
	now := time.Now().UTC()
	identity := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	replacement := identity
	replacement.Generation++
	forward := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Direction:  workexecution.Forward,
		Number:     1,
		Executor:   identity,
		Input: workexecution.Input{
			ID:     ids.New(ids.KindPlan),
			SHA256: strings.Repeat("a", 64),
		},
		AssignedAt: now.Add(-2 * time.Minute),
		Deadline:   now.Add(-time.Minute),
	}
	scope, err := interruptedPostgresCleanupScope(forward, replacement, 10, 15)
	if err != nil {
		t.Fatal(err)
	}
	point := ids.New(ids.KindRecoveryPoint)
	_, key, err := BackingInstanceRestoreStagingIdentity(forward.TaskID, forward.ID, point)
	if err != nil {
		t.Fatal(err)
	}
	readback := InterruptedPostgresCandidateReadback{
		ForwardAttemptID:       forward.ID,
		RecoveryPointID:        point,
		CandidateGrantRevision: 10,
		CleanupGrantRevision:   15,
		CandidateStageVolume:   "gp-pg-instance-" + strings.ToLower(forward.ID),
		SourceRecoveryKey:      [32]byte(key),
		ObservedAt:             now,
	}
	report, err := EncodeInterruptedPostgresCandidateCleanupReport(scope, readback)
	if err != nil {
		t.Fatal(err)
	}
	if old, got, err := OpenInterruptedPostgresCandidateCleanupReport(report, replacement); err != nil ||
		!workexecution.SameAssignment(old, forward) || got != readback {
		t.Fatalf("cleanup report changed exact old attempt or readback: %+v %+v %v", old, got, err)
	}
	if _, _, err := OpenInterruptedPostgresCandidateCleanupReport(report, identity); err == nil {
		t.Fatal("old executor could report replacement cleanup")
	}
	wrong := proto.CloneOf(report)
	wrong.SourceRecoveryKeySha256[0] ^= 0xff
	if _, _, err := OpenInterruptedPostgresCandidateCleanupReport(wrong, replacement); err == nil {
		t.Fatal("unrelated source stage passed cleanup report decoding")
	}
	ack, err := EncodeInterruptedPostgresCandidateCleanupAck(report, 20)
	if revision, openErr := OpenInterruptedPostgresCandidateCleanupAck(ack, scope); err != nil || openErr != nil ||
		revision != 20 {
		t.Fatalf("cleanup ACK lost exact grant or settlement revision: %d %v %v", revision, err, openErr)
	}
	ack.Scope.CleanupGrantRevision++
	if _, err := OpenInterruptedPostgresCandidateCleanupAck(ack, scope); err == nil {
		t.Fatal("ACK for a different cleanup grant passed")
	}
	readback.RetainedContainerID = strings.Repeat("a", 64)
	stopped := InterruptedPostgresStoppedReadback{InterruptedPostgresCandidateReadback: readback,
		ShutdownRevision: 12, TransferRevision: 13, AdoptionDestinationAbsent: true}
	stoppedReport, err := EncodeInterruptedPostgresStoppedCleanupReport(scope, stopped)
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := OpenInterruptedPostgresStoppedCleanupReport(stoppedReport, replacement); err != nil ||
		got != stopped {
		t.Fatalf("stopped readback changed admitted transfer: %+v, %v", got, err)
	}
	stoppedAck, err := EncodeInterruptedPostgresStoppedCleanupAck(stoppedReport, 21)
	if err != nil {
		t.Fatal(err)
	}
	if revision, err := OpenInterruptedPostgresStoppedCleanupAck(stoppedAck, scope, 12, 13, 0, 0); err != nil ||
		revision != 21 {
		t.Fatalf("stopped cleanup lost its exact transfer acknowledgment: %d, %v", revision, err)
	}
	if _, err := OpenInterruptedPostgresStoppedCleanupAck(stoppedAck, scope, 12, 14, 0, 0); err == nil {
		t.Fatal("stopped cleanup acknowledged a different transfer")
	}
	stopped.RetirementRevision = 19
	retired, err := EncodeInterruptedPostgresStoppedCleanupReport(scope, stopped)
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := OpenInterruptedPostgresStoppedCleanupReport(retired, replacement); err != nil || got != stopped {
		t.Fatalf("stopped readback changed recorded custody: %+v, %v", got, err)
	}
	if _, err := EncodeInterruptedPostgresStoppedCleanupAck(retired, 18); err == nil {
		t.Fatal("settlement before custody passed")
	}
	retiredAck, err := EncodeInterruptedPostgresStoppedCleanupAck(retired, 20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenInterruptedPostgresStoppedCleanupAck(retiredAck, scope, 12, 13, 0, 0); err == nil {
		t.Fatal("cleanup under storage custody passed as private cleanup")
	}
	stopped.PlacementRevision = 14
	placedReport, err := EncodeInterruptedPostgresStoppedCleanupReport(scope, stopped)
	if err != nil {
		t.Fatal(err)
	}
	placedAck, err := EncodeInterruptedPostgresStoppedCleanupAck(placedReport, 20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenInterruptedPostgresStoppedCleanupAck(placedAck, scope, 12, 13, 0, 19); err == nil {
		t.Fatal("placed cleanup matched unplaced authority")
	}
	placedReport.RetirementRevision = 0
	if _, _, err := OpenInterruptedPostgresStoppedCleanupReport(placedReport, replacement); err == nil {
		t.Fatal("placed cleanup settled without storage custody")
	}
	assertManagedPostgresStorageRetirementExchange(t, scope, identity, replacement, now)
	stoppedReport.TransferRevision = stoppedReport.ShutdownRevision
	if _, _, err := OpenInterruptedPostgresStoppedCleanupReport(stoppedReport, replacement); err == nil {
		t.Fatal("stopped cleanup accepted a transfer preceding its private shutdown")
	}
	volume := ids.New(ids.KindVolume)
	adopted := InterruptedAdoptedPostgresReadback{InterruptedPostgresCandidateReadback: readback,
		Adopted: DormantPostgresRetirementReadback{
			ForwardAttemptID: forward.ID,
			VerifiedRevision: 13,
			CleanupRevision:  15,
			ContainerID:      strings.Repeat("b", 64),
			VolumeID:         volume,
			DockerName:       "gp_vol_" + strings.ToLower(volume),
			Device:           1,
			Inode:            2,
			ObservedAt:       now.Add(-time.Millisecond),
		}}
	adoptedReport, err := EncodeInterruptedAdoptedPostgresCleanupReport(scope, adopted)
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := OpenInterruptedAdoptedPostgresCleanupReport(adoptedReport, replacement); err != nil ||
		got != adopted {
		t.Fatalf("adopted cleanup report changed the candidate evidence: %+v %v", got, err)
	}
	alias := proto.CloneOf(adoptedReport)
	alias.ContainerId = readback.RetainedContainerID
	if _, _, err := OpenInterruptedAdoptedPostgresCleanupReport(alias, replacement); err == nil {
		t.Fatal("adopted cleanup accepted the private helper as the verified dormant container")
	}
	observation := InterruptedPostgresAdoptedObservation{
		ShutdownRevision: 13, InspectionGrantRevision: 15,
		Dormant: DormantBackingCandidate{
			Input: forward.Input, ArtifactID: ids.New(ids.KindConfig),
			ContainerID: adopted.Adopted.ContainerID, LocalImageID: "sha256:" + strings.Repeat("c", 64),
			ConfigSHA256: [32]byte{1}, DataVolumeID: volume,
			DataDockerName: adopted.Adopted.DockerName, DataDevice: 1, DataInode: 2,
		},
		PriorReference: forward.Input, PriorData: backingchange.PostgresStorageIdentity{Device: 1, Inode: 3},
		ObservedAt: now,
	}
	observed, err := EncodeInterruptedPostgresAdoptedObservation(scope, observation)
	if err != nil {
		t.Fatal(err)
	}
	if old, got, err := OpenInterruptedPostgresAdoptedObservation(observed, replacement); err != nil ||
		!workexecution.SameAssignment(old, forward) || got != observation {
		t.Fatalf("recovery observation changed the retained attempt or evidence: %+v %+v %v", old, got, err)
	}
	if _, _, err := OpenInterruptedPostgresAdoptedObservation(observed, identity); err == nil {
		t.Fatal("original generation reported a replacement observation")
	}
	mismatched := proto.CloneOf(observed)
	mismatched.InspectionGrantRevision--
	if _, _, err := OpenInterruptedPostgresAdoptedObservation(mismatched, replacement); err == nil {
		t.Fatal("adoption observation accepted a different inspection grant")
	}
	mismatched = proto.CloneOf(observed)
	mismatched.PriorDataInode = observation.Dormant.DataInode
	if _, _, err := OpenInterruptedPostgresAdoptedObservation(mismatched, replacement); err == nil {
		t.Fatal("adoption observation aliased the predecessor and candidate data")
	}
}
