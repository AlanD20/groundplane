package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BAK-24: the bridge may acquire only the initial effect of the exact native
// MySQL restore. A reconnect uses the captured candidate grant revision.
func TestDirectMySQLCandidateBridgeUsesOnlyInitialEffect(t *testing.T) {
	now := time.Now().UTC()
	assigned := now.Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	input := func(digit string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(digit, 64)}
	}
	restore, absence := input("a"), input("b")
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Operation: backingchange.RestoreInstance, Mode: backingchange.Direct, Maintenance: true,
		RecoveryPoint: ids.New(ids.KindRecoveryPoint), RestoreArtifact: &restore, PriorAbsence: &absence,
		CandidateInput: input("c"), CandidateVolume: ids.New(ids.KindVolume), Consumers: input("d")}
	reference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input, attempt.StartedAt = reference, &assigned
	cutover, err := plan.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	bound := executionplan.BoundBackingChange{Attempt: attempt, Plan: plan, Cutover: cutover,
		Artifact: &agentpb.BackupInstanceRestoreArtifact{Archive: &agentpb.BackupInstanceArchiveEvidence{
			Format: agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
		}}}
	effect, err := directMySQLCandidateEffect(bound, attempt, now)
	if err != nil || effect.Plan != reference || effect.Sequence != 1 || effect.Step != backingchange.VerifyCandidate {
		t.Fatalf("bridge selected an unrelated first effect: %+v %v", effect, err)
	}
	bound.Cutover.Pending, bound.PendingGrantRevision = &effect, 23
	if resumed, err := directMySQLCandidateEffect(bound, attempt, now); err != nil || resumed != effect {
		t.Fatalf("bridge failed to rejoin the existing candidate grant: %+v %v", resumed, err)
	}
	bound.PendingGrantRevision = 0
	if _, err := directMySQLCandidateEffect(bound, attempt, now); err == nil {
		t.Fatal("bridge accepted a pending effect without its committed revision")
	}
	bound.PendingGrantRevision = 23
	if _, err := directMySQLCandidateEffect(bound, attempt, attempt.Deadline); err == nil {
		t.Fatal("expired attempt could acquire MySQL candidate authority")
	}
	forged := effect
	forged.Step = backingchange.EnableCandidate
	bound.Cutover.Pending = &forged
	if _, err := directMySQLCandidateEffect(bound, attempt, now); err == nil {
		t.Fatal("isolated MySQL bridge attempted a serving mutation")
	}
	bound.Cutover.Pending = &effect
	bound.Cutover.Receipts = []backingchange.Receipt{{Effect: effect}}
	if _, err := directMySQLCandidateEffect(bound, attempt, now); err == nil {
		t.Fatal("settled candidate verification could start another isolated loader")
	}
}

func TestDirectMySQLCandidateBridgeRequiresAssignmentBeforeRequest(t *testing.T) {
	exchange, _ := nativeStartClockFixture(t, time.Now().UTC())
	if _, err := exchange.PrepareDirectMySQLCandidate(t.Context(), nil, workexecution.Attempt{}, &backupruntime.Staging{}, nil); err == nil {
		t.Fatal("bridge accepted a missing candidate assignment")
	}
	select {
	case message := <-exchange.outgoing:
		t.Fatalf("bridge requested native authority without a candidate assignment: %v", message.GetPayload())
	default:
	}
}
