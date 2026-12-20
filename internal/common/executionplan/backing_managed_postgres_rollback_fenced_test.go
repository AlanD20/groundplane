package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackFencedReportReopensReviewedPairAndCheckpoint(t *testing.T) {
	t.Parallel()
	attempt, snapshot, _ := managedPostgresRollbackAssignmentFixtureWithArtifact(t)
	saved, grant, report := managedPostgresRollbackFencedFixture(t, attempt, snapshot)
	preflight := report.PreflightEvidence
	route := report.Route.ActiveGeneration
	if err := ValidateManagedPostgresRollbackFencedObservation(attempt, saved, grant, report); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*ManagedPostgresRollbackFencedObservation){
		"different inode": func(value *ManagedPostgresRollbackFencedObservation) { value.Candidate.Storage.Inode++ },
		"different preflight proof": func(value *ManagedPostgresRollbackFencedObservation) {
			value.PreflightEvidence.SHA256 = strings.Repeat("f", 64)
		},
		"candidate stopped before grant": func(value *ManagedPostgresRollbackFencedObservation) {
			value.Candidate.FinishedAt = grant.AdmittedAt.Add(-time.Nanosecond)
		},
		"changed route": func(value *ManagedPostgresRollbackFencedObservation) {
			value.Route = backingendpoint.ManagedObservation{ActiveGeneration: route + 1, RestartGeneration: route + 1, SavedGeneration: route + 1}
		},
		"changed live and saved digest": func(value *ManagedPostgresRollbackFencedObservation) { value.ConfigSHA256 = strings.Repeat("f", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			altered := report
			change(&altered)
			if ValidateManagedPostgresRollbackFencedObservation(attempt, saved, grant, altered) == nil {
				t.Fatal("accepted a substituted fenced pair or endpoint")
			}
		})
	}

	wire, err := EncodeManagedPostgresRollbackFencedReport(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	opened, decoded, err := OpenManagedPostgresRollbackFencedReport(wire, attempt.Executor)
	if err != nil || !workexecution.SameAssignment(opened, attempt) || !opened.StartedAt.Equal(*attempt.StartedAt) ||
		decoded != report {
		t.Fatalf("fence report changed across wire: %v", err)
	}
	wrong := proto.CloneOf(wire)
	wrong.Candidate.ExitCode = nil
	if _, _, err := OpenManagedPostgresRollbackFencedReport(wrong, attempt.Executor); err == nil {
		t.Fatal("reported a fenced runtime without explicit successful exit")
	}
	proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("e", 64)}
	ack, err := EncodeManagedPostgresRollbackFencedAck(wire, 28, proof)
	if err != nil {
		t.Fatal(err)
	}
	if receipt, err := OpenManagedPostgresRollbackFencedAck(ack, wire); err != nil ||
		receipt != (ManagedPostgresRollbackFencedReceipt{Revision: 28, Proof: proof}) {
		t.Fatalf("exact committed receipt did not reopen: %v", err)
	}
	wrong = proto.CloneOf(wire)
	wrong.Candidate.DataInode++
	if _, err := OpenManagedPostgresRollbackFencedAck(ack, wrong); err == nil {
		t.Fatal("receipt acknowledged a different stopped runtime")
	}
	if _, err := EncodeManagedPostgresRollbackFencedAck(wire, grant.Revision, proof); err == nil {
		t.Fatal("grant revision could masquerade as committed receipt")
	}
	if _, err := EncodeManagedPostgresRollbackFencedAck(wire, 28, preflight); err == nil {
		t.Fatal("preflight could masquerade as completed fence proof")
	}
	saved.FenceRevision, saved.CheckpointRevision, saved.FenceProof, saved.Fenced = 28, 28, proof, &report
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, saved)
	if err != nil {
		t.Fatal(err)
	}
	_, resumed, err := OpenManagedPostgresRollbackAssignment(assignment, attempt.Executor)
	if err != nil || resumed.FenceRevision != 28 || resumed.FenceProof != proof || resumed.Fenced == nil ||
		*resumed.Fenced != report || resumed.Progress.Pending != nil || len(resumed.Progress.Receipts) != 0 {
		t.Fatalf("reopened checkpoint lost immutable receipt or gained new effect authority: %v", err)
	}
	saved.CheckpointRevision--
	if _, err := EncodeManagedPostgresRollbackAssignment(attempt, saved); err == nil {
		t.Fatal("accepted fenced evidence that was not committed with the checkpoint")
	}
	saved.CheckpointRevision++
	saved.Preflight = nil
	if _, err := EncodeManagedPostgresRollbackAssignment(attempt, saved); err == nil {
		t.Fatal("accepted completed fence without its exact preflight")
	}
}

func managedPostgresRollbackFencedFixture(
	t *testing.T,
	attempt workexecution.Attempt,
	saved ManagedPostgresRollbackAssignment,
) (ManagedPostgresRollbackAssignment, ManagedPostgresRollbackFenceAdmission, ManagedPostgresRollbackFencedObservation) {
	t.Helper()
	observed := ManagedPostgresRollbackPreflightObservation{CurrentContainerID: saved.Current.Primary.ContainerID,
		CurrentStartedAt: saved.Current.Primary.StartedAt, CurrentStorage: saved.Current.PrimaryStorage,
		OriginalStorage: saved.Original.PrimaryStorage, OriginalFence: saved.OriginalFence,
		EnvoyReadback: managedRollbackEnvoyFixture(t, saved.Current), ObservedAt: attempt.StartedAt.Add(time.Second)}
	preflight, err := ValidateManagedPostgresRollbackPreflight(attempt, saved, observed)
	if err != nil {
		t.Fatal(err)
	}
	saved.Preflight, saved.PreflightRevision = &observed, 24
	pending, err := saved.Progress.Begin(saved.Plan)
	if err != nil {
		t.Fatal(err)
	}
	grant := ManagedPostgresRollbackFenceAdmission{
		Effect:     *pending.Pending,
		Revision:   25,
		AdmittedAt: observed.ObservedAt.Add(time.Second),
	}
	route := saved.Current.Route.Generation
	report := ManagedPostgresRollbackFencedObservation{GrantRevision: grant.Revision, PreflightEvidence: preflight,
		Original: saved.OriginalFence, Candidate: PostgresRollbackFencedRuntime{ContainerID: saved.Current.Primary.ContainerID,
			StartedAt: saved.Current.Primary.StartedAt, FinishedAt: grant.AdmittedAt.Add(time.Second), Storage: saved.Current.PrimaryStorage},
		Route: backingendpoint.ManagedObservation{
			ActiveGeneration:  route,
			RestartGeneration: route,
			SavedGeneration:   route,
		},
		ConfigSHA256: saved.Current.ConfigSHA256, ObservedAt: grant.AdmittedAt.Add(2 * time.Second)}
	return saved, grant, report
}
