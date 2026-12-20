package backupruntime

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestPostgresInstanceCandidateRequiresItsGrantedRunningAttempt(t *testing.T) {
	grant, now := postgresCandidateGrantFixture(t)
	if err := validatePostgresInstanceCandidateGrant(grant, now); err != nil {
		t.Fatalf("rejected an approved candidate with no surviving original: %v", err)
	}
	for _, test := range []struct {
		name   string
		change func(*postgresInstanceCandidateGrant)
	}{
		{"uncommitted grant", func(g *postgresInstanceCandidateGrant) { g.GrantRevision = 0 }},
		{"other effect", func(g *postgresInstanceCandidateGrant) { g.Effect.Step = backingchange.EnableCandidate }},
		{"other candidate volume", func(g *postgresInstanceCandidateGrant) {
			g.Effect.Target.VolumeID = ids.New(ids.KindVolume)
		}},
		{"other planned service", func(g *postgresInstanceCandidateGrant) { g.Plan.Service = ids.New(ids.KindService) }},
		{"other Agent incarnation", func(g *postgresInstanceCandidateGrant) { g.Executor.Generation++ }},
		{"different attempt input", func(g *postgresInstanceCandidateGrant) {
			g.Attempt.Input = postgresCandidateInput("other native work")
		}},
		{"unstarted attempt", func(g *postgresInstanceCandidateGrant) { g.Attempt.StartedAt = nil }},
		{"recovery attempt", func(g *postgresInstanceCandidateGrant) { g.Attempt.Direction = workexecution.Recovery }},
		{"expired attempt", func(g *postgresInstanceCandidateGrant) { g.Attempt.Deadline = now }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := grant
			test.change(&changed)
			if err := validatePostgresInstanceCandidateGrant(changed, now); err == nil {
				t.Fatal("accepted substituted candidate authority")
			}
		})
	}
}

func TestPostgresInstanceCandidateResumeRequiresExactDurableLaunch(t *testing.T) {
	grant, _ := postgresCandidateGrantFixture(t)
	binding := postgresInstanceCandidateBinding{
		Effect: grant.Effect, GrantRevision: grant.GrantRevision, TaskID: grant.Attempt.TaskID,
		WorkItemID: grant.Attempt.WorkItemID, AttemptID: grant.Attempt.ID, Executor: grant.Executor,
		RestoreInput: *grant.Plan.RestoreArtifact, ImageReference: "postgres:16.13-alpine@sha256:" + strings.Repeat("a", 64),
		ImageID: "sha256:" + strings.Repeat("b", 64), CatalogSHA256: sha256.Sum256([]byte("catalog")),
	}
	request := pginstancebackup.RestoreCandidateRequest{
		Stage: instancestage.Spec{
			TaskID:    binding.TaskID,
			AttemptID: binding.AttemptID,
			Engine:    instancestage.Postgres,
		},
		PointID: grant.Plan.RecoveryPoint, ImageReference: binding.ImageReference, ImageID: binding.ImageID,
		ExpectedCatalogSHA256: binding.CatalogSHA256,
	}
	launch := postgresInstanceCandidateLaunch{
		Binding: binding,
		Storage: postgresInstanceCandidateInodes{Device: 5, PayloadInode: 7, DataInode: 9},
		Engine: pginstancebackup.RestoreCandidateLaunch{
			PointID: request.PointID, ContainerID: strings.Repeat("c", 64), StageVolumeName: request.Stage.VolumeName(),
		},
	}
	if err := launch.validate(binding, request); err != nil {
		t.Fatal(err)
	}
	wire := launch.wire()
	if restored, err := openPostgresInstanceCandidateLaunch(wire, binding, request); err != nil || restored != launch {
		t.Fatalf("native lookup lost exact launch authority: %+v, %v", restored, err)
	}
	wire.GetPostgres().StageVolumeName += "-foreign"
	if _, err := openPostgresInstanceCandidateLaunch(wire, binding, request); err == nil {
		t.Fatal("native lookup accepted a different attempt stage")
	}
	for _, test := range []struct {
		name   string
		change func(*postgresInstanceCandidateLaunch)
	}{
		{"other grant", func(r *postgresInstanceCandidateLaunch) { r.Binding.GrantRevision++ }},
		{"other attempt", func(r *postgresInstanceCandidateLaunch) { r.Binding.AttemptID = ids.New(ids.KindAttempt) }},
		{"other image", func(r *postgresInstanceCandidateLaunch) { r.Binding.ImageID = "sha256:" + strings.Repeat("d", 64) }},
		{"other point", func(r *postgresInstanceCandidateLaunch) { r.Engine.PointID = ids.New(ids.KindRecoveryPoint) }},
		{"other stage", func(r *postgresInstanceCandidateLaunch) { r.Engine.StageVolumeName += "-foreign" }},
		{"invalid container", func(r *postgresInstanceCandidateLaunch) { r.Engine.ContainerID = strings.Repeat("F", 64) }},
		{"unidentified data", func(r *postgresInstanceCandidateLaunch) { r.Storage.DataInode = r.Storage.PayloadInode }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := launch
			test.change(&changed)
			// A mismatched launch must fail before touching even the stage manager.
			_, err := resumePostgresInstanceCandidate(t.Context(), binding, request, changed,
				PostgresInstanceCandidateDependencies{})
			if err == nil {
				t.Fatal("resumed an unrelated launch")
			}
		})
	}

	evidence := pginstancebackup.RestoreCandidateEvidence{
		ContainerID: launch.Engine.ContainerID, ImageID: request.ImageID, StartedAt: time.Now().UTC(),
		ServerVersion: "16.13", CatalogSHA256: request.ExpectedCatalogSHA256,
		Storage: pginstancebackup.RestoreCandidateStorage{
			Stage: request.Stage, DockerVolume: launch.Engine.StageVolumeName,
			PayloadDevice: launch.Storage.Device, PayloadInode: launch.Storage.PayloadInode,
			DataDirectory: "data", DataDevice: launch.Storage.Device, DataInode: launch.Storage.DataInode,
		},
	}
	if result, err := launch.result(request, evidence); err != nil || result.Runtime != evidence ||
		result.Launch != launch {
		t.Fatalf("lost exact candidate runtime evidence: %+v, %v", result, err)
	}
	image, err := hex.DecodeString(strings.TrimPrefix(evidence.ImageID, "sha256:"))
	if err != nil {
		t.Fatal(err)
	}
	observation := executionplan.PostgresRecoveryObservation{
		ContainerID: evidence.ContainerID, StartedAt: evidence.StartedAt, ServerVersion: evidence.ServerVersion,
		ImageID: [sha256.Size]byte(
			image,
		), CatalogSHA256: evidence.CatalogSHA256, PayloadDevice: evidence.Storage.PayloadDevice,
		PayloadInode: evidence.Storage.PayloadInode, DataInode: evidence.Storage.DataInode,
	}
	checkpoint := executionplan.EncodePostgresRecoveryObservation(observation)
	resumed, err := restoreRecordedPostgresRecovery(request, launch, checkpoint)
	if err != nil || resumed.Runtime != evidence || resumed.Launch != launch {
		t.Fatalf("saved recovery observation cannot resume shutdown: %#v, %v", resumed, err)
	}
	checkpoint.DataInode++
	if _, err := restoreRecordedPostgresRecovery(request, launch, checkpoint); err == nil {
		t.Fatal("resumed shutdown with a changed recovery data inode")
	}
	finished := evidence.StartedAt.Add(time.Second)
	shutdownWire := executionplan.EncodePostgresShutdownObservation(executionplan.PostgresShutdownObservation{
		ContainerID: evidence.ContainerID, StartedAt: evidence.StartedAt, FinishedAt: finished,
		ControlSHA256: sha256.Sum256([]byte("clean shutdown")),
	})
	shutdown, err := restoreRecordedPostgresShutdown(
		evidence,
		observation,
		shutdownWire,
		grant.Attempt.Deadline,
		finished,
	)
	if err != nil || shutdown.Verified != evidence || !shutdown.FinishedAt.Equal(finished) {
		t.Fatalf("saved shutdown observation cannot resume storage adoption: %#v, %v", shutdown, err)
	}
	shutdownWire.ContainerId = strings.Repeat("d", 64)
	if _, err := restoreRecordedPostgresShutdown(evidence, observation, shutdownWire, grant.Attempt.Deadline, finished); err == nil {
		t.Fatal("resumed storage adoption with a foreign shutdown")
	}
	evidence.Storage.DataInode++
	if _, err := launch.result(request, evidence); err == nil {
		t.Fatal("acknowledged PostgreSQL startup on a different data inode")
	}
}

func TestPostgresInstanceCandidateTransferRequiresApprovedDirectoryAndVolume(t *testing.T) {
	grant, _ := postgresCandidateGrantFixture(t)
	root := "/var/lib/groundplane/vol"
	volumeDir := path.Join(root, "platform", grant.Plan.BackingProject, grant.Plan.Environment)
	volumeName := "db-" + strings.ToLower(grant.Plan.CandidateVolume)
	compose := &agentpb.ComposeArtifact{AuthorizedVolumeDir: volumeDir,
		Volumes: []*agentpb.ComposeVolume{{VolumeId: grant.Plan.CandidateVolume, ComposeName: volumeName}}}
	absence := &backingchange.DirectPredecessorAbsence{
		HostID:                    grant.Attempt.Executor.HostID,
		ProjectID:                 grant.Plan.BackingProject,
		EnvironmentID:             grant.Plan.Environment,
		ServiceID:                 grant.Plan.Service,
		ConsumerNetworkID:         ids.New(ids.KindNetwork),
		AuthorizedVolumeDirectory: volumeDir,
	}
	bound := executionplan.BoundBackingChange{Attempt: grant.Attempt, Plan: grant.Plan,
		Runtime: &agentpb.BackingInstanceRuntime{Compose: compose}, PriorAbsence: absence}
	target, err := postgresCandidateTransferTarget(bound, root)
	if err != nil || target.AuthorizedVolumeDir != volumeDir || target.CandidateComposeKey != volumeName ||
		target.PriorVolumeID != "" {
		t.Fatalf("approved missing-primary volume was rejected: %#v, %v", target, err)
	}
	compose.Volumes[0].ComposeName = "another-directory"
	if _, err := postgresCandidateTransferTarget(bound, root); err == nil {
		t.Fatal("adoption accepted an alternate directory for the candidate volume")
	}
	compose.Volumes[0].ComposeName = volumeName
	if _, err := postgresCandidateTransferTarget(bound, root+"-alternate"); err == nil {
		t.Fatal("adoption accepted a different volume root")
	}
	bound.Plan.PriorVolume = ids.New(ids.KindVolume)
	absence.RetainedVolume = &backingchange.RetainedPredecessorVolume{ID: bound.Plan.PriorVolume, Key: "previous-data"}
	target, err = postgresCandidateTransferTarget(bound, root)
	if err != nil || target.PriorVolumeID != bound.Plan.PriorVolume || target.PriorComposeKey != "previous-data" {
		t.Fatalf("adoption lost the retained predecessor volume guard: %#v, %v", target, err)
	}
	absence.RetainedVolume.Key = target.CandidateComposeKey
	if _, err := postgresCandidateTransferTarget(bound, root); err == nil {
		t.Fatal("adoption accepted the same directory for candidate and missing predecessor")
	}
}

func postgresCandidateGrantFixture(t *testing.T) (postgresInstanceCandidateGrant, time.Time) {
	t.Helper()
	now := time.Now().UTC()
	start := now.Add(-time.Second)
	restoreInput := postgresCandidateInput("sealed point")
	absence := postgresCandidateInput("attested missing primary")
	plan := backingchange.Plan{
		ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Operation: backingchange.RestoreInstance, Mode: backingchange.Direct, Maintenance: true,
		RecoveryPoint: ids.New(ids.KindRecoveryPoint), RestoreArtifact: &restoreInput, PriorAbsence: &absence,
		CandidateInput: postgresCandidateInput("approved runtime"), CandidateVolume: ids.New(ids.KindVolume),
		Consumers: postgresCandidateInput("consumer impact"),
	}
	reference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := plan.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	ready, err := cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	executor := workexecution.Identity{
		Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1,
	}
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem), TaskID: ids.New(ids.KindTask),
		Number: 1, Executor: executor, Direction: workexecution.Forward, Input: reference,
		AssignedAt: now.Add(-2 * time.Second), StartedAt: &start, Deadline: now.Add(time.Hour),
	}
	return postgresInstanceCandidateGrant{
		Plan: plan, Effect: *ready.Pending, GrantRevision: 11, Executor: executor, Attempt: attempt,
	}, now
}

func postgresCandidateInput(label string) workexecution.Input {
	digest := sha256.Sum256([]byte(label))
	return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: hex.EncodeToString(digest[:])}
}
