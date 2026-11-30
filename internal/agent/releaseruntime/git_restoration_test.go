package releaseruntime

import (
	"bytes"
	"crypto/sha256"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// SVC-15. A combined Git Deploy compensates its actual successful Release on
// the application Host. A different edge receipt cannot resume its journal.
func TestGitRestorationDeliveryAndReplayBindExactAncestry(t *testing.T) {
	for _, mode := range []string{"restored forward", "restored recovery", "never started"} {
		t.Run(mode, func(t *testing.T) {
			input := gitRestorationInput(t, mode)
			message, err := releaseexecution.EncodeRecoveryAssignment(input)
			if err != nil {
				t.Fatal(err)
			}
			if len(message.Failure) != 0 || len(message.GroupRestoration) != 0 {
				t.Fatal("Git compensation masqueraded as failed Release or Group work")
			}
			opened, err := OpenRecovery(message, input.Input.Attempt.Executor, environmentpath.DefaultVolumeRoot)
			if err != nil || !releaseexecution.EqualGitRestoration(opened.Git, input.Git) ||
				opened.RecoveryActionCount() != 6 {
				t.Fatalf("could not open exact Git compensation: %v", err)
			}
			opened.Input.Attempt.StartedAt = input.Input.Attempt.StartedAt
			verifyGitRestorationReplay(t, opened)
			message.GroupRestoration = []byte("{}")
			if _, err := OpenRecovery(message, input.Input.Attempt.Executor, environmentpath.DefaultVolumeRoot); err == nil {
				t.Fatal("accepted ambiguous Git and Group restoration authority")
			}
			foreign := input
			foreign.Input.Attempt.Executor.HostID = ids.New(ids.KindHost)
			if _, err := releaseexecution.EncodeRecoveryAssignment(foreign); err == nil {
				t.Fatal("accepted Git restoration on another application Host")
			}
		})
	}
}

func verifyGitRestorationReplay(t *testing.T, input releaseexecution.RecoveryInput) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal")
	journal, err := agentworkjournal.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	at := *input.Input.Attempt.StartedAt
	initial, err := releaseexecution.NewRecoveryProgress(input, at)
	if err != nil {
		t.Fatal(err)
	}
	begin, err := initial.Begin(input, at.Add(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	report, err := journal.PrepareRecovery(t.Context(), input, begin)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := report.Checkpoint(input)
	if err != nil {
		t.Fatal(err)
	}
	if err := journal.AcknowledgeRecovery(t.Context(), ack); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = agentworkjournal.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := journal.Close(); err != nil {
			t.Error(err)
		}
	})
	_, saved, err := journal.LoadRecovery(t.Context(), input)
	if err != nil || saved == nil || saved.Ack == nil || !releaseexecution.EqualCheckpoint(*saved.Ack, ack) {
		t.Fatalf("exact restoration receipt did not survive journal reopen: %v", err)
	}
	changed := input
	changed.Git = releaseexecution.CloneGitRestoration(input.Git)
	if changed.Git.Edge != nil {
		changed.Git.Edge.Result.SHA256 = strings.Repeat("c", 64)
	} else {
		changed.Git.NoStart.Result.SHA256 = strings.Repeat("c", 64)
	}
	if _, _, err := journal.LoadRecovery(t.Context(), changed); err == nil {
		t.Fatal("an altered edge result inherited existing restoration evidence")
	}
}

func gitRestorationInput(t *testing.T, mode string) releaseexecution.RecoveryInput {
	t.Helper()
	input := failureHookInput(t, false)
	input.Failure = releaseexecution.Failure{}
	input.Forward.Outcome = workexecution.Succeeded
	input.Forward.Result = &workexecution.Input{ID: input.Forward.Input.ID, SHA256: strings.Repeat("9", 64)}
	input.Input.Attempt.ID = ids.New(ids.KindAttempt)
	input.Input.Attempt.WorkItemID = ids.New(ids.KindWorkItem)
	input.Input.Attempt.Number = 1
	input.Input.Attempt.Direction = workexecution.Forward
	input.Input.Attempt.Input.SHA256 = strings.Repeat("d", 64)
	finished := input.Forward.FinishedAt.Add(2 * time.Second)
	assigned := finished.Add(time.Second)
	input.Input.Attempt.AssignedAt, input.Input.Attempt.StartedAt = assigned, &assigned
	result := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	edge := input.Forward
	edge.ID, edge.WorkItemID, edge.Executor.HostID = ids.New(
		ids.KindAttempt,
	), ids.New(
		ids.KindWorkItem,
	), ids.New(
		ids.KindHost,
	)
	edgeStarted := input.Forward.FinishedAt.Add(time.Second)
	edge.AssignedAt, edge.StartedAt, edge.FinishedAt, edge.Result = edgeStarted, &edgeStarted, &finished, &result
	edge.Outcome = workexecution.Failed
	if mode == "restored recovery" {
		edge.Number, edge.Direction, edge.Outcome = 2, workexecution.Recovery, workexecution.Succeeded
	}
	var noStart *releaseexecution.GitRestorationNoStart
	edgeAttempt := &edge
	if mode == "never started" {
		// No Start can be proved before the independent Release finishes.
		noStart = &releaseexecution.GitRestorationNoStart{TaskID: edge.TaskID, WorkItemID: edge.WorkItemID,
			Outcome: workexecution.Cancelled, Result: result, SettledAt: *input.Forward.StartedAt}
		edgeAttempt = nil
	}
	deploy := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("e", 64)}
	authority, err := releaseexecution.NewGitRestorationAuthority(deploy, input.Forward, edgeAttempt, noStart)
	if err != nil {
		t.Fatal(err)
	}
	input.Git = authority
	input.Input.Release.Predecessor = capturedGitPredecessor(t, input.Input.Release)
	return input
}

func capturedGitPredecessor(t *testing.T, release *agentpb.ReleaseWorkInput) *agentpb.ReleaseWorkPredecessor {
	t.Helper()
	volume, err := environmentpath.Derive(environmentpath.DefaultVolumeRoot, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindTenant, TenantID: ids.New(ids.KindTenant),
		ProjectID: ids.New(ids.KindProject), EnvironmentID: release.EnvironmentId,
	})
	if err != nil {
		t.Fatal(err)
	}
	release.Candidate.AuthorizedVolumeDir = volume
	prior := proto.CloneOf(release.Candidate)
	prior.ArtifactId = ids.New(ids.KindConfig)
	priorRelease := ids.New(ids.KindDeployment)
	for _, label := range prior.Services[0].ExpectedLabels {
		if label.Key == "com.groundplane.release-id" {
			label.Value = priorRelease
		}
	}
	prior.CanonicalYaml = bytes.ReplaceAll(prior.CanonicalYaml, []byte(release.ReleaseId), []byte(priorRelease))
	digest := sha256.Sum256(prior.CanonicalYaml)
	prior.YamlSha256 = digest[:]
	sealed, err := (proto.MarshalOptions{Deterministic: true}).Marshal(prior)
	if err != nil {
		t.Fatal(err)
	}
	return &agentpb.ReleaseWorkPredecessor{ReleaseId: priorRelease, Target: "singleton", CurrentArtifact: sealed}
}
