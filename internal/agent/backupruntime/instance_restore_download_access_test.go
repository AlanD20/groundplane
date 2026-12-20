package backupruntime

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestInstanceRestoreDownloadAccessIsLazyAndConfined(t *testing.T) {
	selection, files := instanceRestoreFixture(t)
	selection.Encryption.SecretSlotId = backupsecret.CurrentAgeIdentitySlotID
	selection.Encryption.SecretSlot = selection.Object.Connector.Connector
	artifact := &agentpb.BackupInstanceRestoreArtifact{
		BackingProjectId: ids.New(ids.KindProject), BackingServiceId: ids.New(ids.KindService),
		EnvironmentId: selection.EnvironmentID, SourceId: selection.SourceID, PointId: selection.PointID,
		PointModRevision: 7, Object: selection.Object, ExpectedEvidence: selection.ExpectedEvidence,
		Encryption: selection.Encryption, Archive: selection.Archive, Staging: selection.Staging,
	}
	encoded, artifactRef, err := executionplan.CaptureBackupInstanceRestoreArtifact(ids.New(ids.KindPlan), artifact)
	if err != nil {
		t.Fatal(err)
	}
	ref := func(fill string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(fill, 64)}
	}
	absence := ref("a")
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: artifact.BackingProjectId,
		Environment: artifact.EnvironmentId, Service: artifact.BackingServiceId, Operation: backingchange.RestoreInstance,
		Mode: backingchange.Direct, Maintenance: true, RecoveryPoint: artifact.PointId, RestoreArtifact: &artifactRef,
		PriorAbsence: &absence, CandidateInput: ref("b"), CandidateVolume: ids.New(ids.KindVolume), Consumers: ref("c")}
	planRef, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := (backingchange.Cutover{Plan: planRef}).Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	startedAt := time.Now().UTC()
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
			AgentID: ids.New(ids.KindAgent), Generation: 1},
		Direction:  workexecution.Forward,
		Input:      planRef,
		AssignedAt: startedAt,
		StartedAt:  &startedAt,
		Deadline:   startedAt.Add(time.Minute),
	}
	witness := &instanceDownloadExchangeTest{t: t, attempt: attempt, identity: files.identity}
	open, err := NewInstanceRestoreDownloadAccess(attempt, plan, *cutover.Pending, 12, encoded, witness)
	if err != nil {
		t.Fatal(err)
	}
	if witness.registered || witness.requested {
		t.Fatal("constructing a replay candidate eagerly requested credentials")
	}
	// This test exercises authorization only. It never uses the filesystem lease.
	stage := &backupstage.Stage{}
	download, release, err := open(t.Context(), stage)
	if err != nil {
		t.Fatal(err)
	}
	if !witness.requested || len(witness.consumed) != 1 ||
		witness.consumed[0] != agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_CURRENT_AGE_IDENTITY ||
		!bytes.Equal(download.Identity, files.identity) || download.Authority != nil || download.Stage != stage {
		t.Fatal("opening the download did not take exactly the current age slot")
	}
	if err := download.Store.GetExact(t.Context(), backupobject.Object{}, &bytes.Buffer{}); err == nil {
		t.Fatal("instance restore sent a request for another object")
	}
	if err := download.Store.DeleteExact(t.Context(), backupobject.Object{}); err == nil || len(witness.consumed) != 1 {
		t.Fatal("object client accepted a mutation or consumed S3 slots without an exact read")
	}
	if _, _, err := open(t.Context(), stage); err == nil {
		t.Fatal("started grant opened two credential scopes")
	}
	release()
	release()
	if witness.released != 1 || !bytes.Equal(download.Identity, make([]byte, len(download.Identity))) {
		t.Fatal("releasing the credential scope did not clear it exactly once")
	}
}

type instanceDownloadExchangeTest struct {
	t          *testing.T
	attempt    workexecution.Attempt
	identity   []byte
	registered bool
	requested  bool
	consumed   []agentpb.BackupSecretSlotPurpose
	released   int
}

func (exchange *instanceDownloadExchangeTest) RegisterInstanceRestoreSecrets(wire *agentpb.WorkAttemptIdentity,
	plan backingchange.Plan, effect backingchange.Effect, encoded []byte,
) error {
	got, err := workexecution.DecodeAgentAttempt(wire, exchange.attempt.Executor)
	if err != nil || !workexecution.SameAssignment(got, exchange.attempt) || exchange.registered {
		exchange.t.Fatal("registered unexpected restore attempt")
	}
	if _, _, err := executionplan.OpenBackingInstanceRestoreSecretSource(got, plan, effect, encoded); err != nil {
		exchange.t.Fatal(err)
	}
	exchange.registered = true
	return nil
}

func (exchange *instanceDownloadExchangeTest) RequestBackupSecrets(
	_ context.Context,
	wire *agentpb.WorkAttemptIdentity,
	ordinal uint32,
) error {
	if !exchange.registered || exchange.requested || ordinal != 0 || wire.AttemptId != exchange.attempt.ID {
		exchange.t.Fatal("requested unexpected restore slot scope")
	}
	exchange.requested = true
	return nil
}

func (exchange *instanceDownloadExchangeTest) ConsumeBackupSecret(_ context.Context, wire *agentpb.WorkAttemptIdentity,
	ordinal uint32, purpose agentpb.BackupSecretSlotPurpose, consume func([]byte) error,
) error {
	if !exchange.requested || wire.AttemptId != exchange.attempt.ID || ordinal != 0 {
		exchange.t.Fatal("consumed credential for an unexpected scope")
	}
	exchange.consumed = append(exchange.consumed, purpose)
	value := bytes.Clone(exchange.identity)
	defer clear(value)
	return consume(value)
}

func (exchange *instanceDownloadExchangeTest) ReleaseBackupSecrets(attemptID string) {
	if attemptID != exchange.attempt.ID {
		exchange.t.Fatal("released credential scope of another attempt")
	}
	exchange.released++
}
