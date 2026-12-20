package composehelpercontainer

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/mount"
)

func TestPostgresDormantHelperHasExactOwnerAndOnlyApprovedMounts(t *testing.T) {
	engine := newFakeEngine(nil)
	executor, err := NewWithEngine(engine, helperImage)
	if err != nil {
		t.Fatal(err)
	}
	root := "/srv/groundplane-data"
	plan := backingchange.Plan{BackingProject: ids.New(ids.KindProject), Environment: ids.New(ids.KindEnvironment),
		CandidateVolume: ids.New(ids.KindVolume), CandidateInput: workexecution.Input{SHA256: "candidate-digest"}}
	directory := root + "/platform/" + plan.BackingProject + "/" + plan.Environment
	bound := executionplan.BoundBackingChange{Plan: plan, Attempt: workexecution.Attempt{ID: ids.New(ids.KindAttempt),
		TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem), Direction: workexecution.Forward,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 7,
		}},
		Runtime: &agentpb.BackingInstanceRuntime{Compose: &agentpb.ComposeArtifact{AuthorizedVolumeDir: directory}}}
	request := composehelper.PostgresDormantHelperRequest{
		Input: composehelper.DormantPostgresRestoreInput{Plan: plan, VolumeRoot: root,
			Adopted: pginstancebackup.RestoreCandidateTransfer{
				VolumeID:   plan.CandidateVolume,
				DataDevice: 17,
				DataInode:  29,
			}},
		Deadline: time.Now().Add(time.Minute),
	}
	options := executor.postgresDormantHelperOptions(bound, request)
	if options.Name != "gp-postgres-dormant-"+bound.Attempt.ID || options.Config.Image != helperImage ||
		!slices.Equal(options.Config.Cmd, []string{composehelper.PostgresDormantHelperCommand}) ||
		!slices.Equal(options.Config.Env, []string{environmentdirectoryhelper.VolumeRootEnv + "=" + root}) ||
		options.HostConfig.NetworkMode != "none" || !options.HostConfig.ReadonlyRootfs || options.HostConfig.Privileged ||
		!slices.Equal(options.HostConfig.CapDrop, []string{"ALL"}) {
		t.Fatalf("dormant helper lost command or confinement: %+v", options)
	}
	mounts := options.HostConfig.Mounts
	if len(mounts) != 2 || mounts[0].Type != mount.TypeBind || mounts[0].Source != dockerSocketPath ||
		mounts[0].Target != dockerSocketPath ||
		mounts[1].Type != mount.TypeBind ||
		mounts[1].Source != directory ||
		mounts[1].Target != directory ||
		!mounts[1].ReadOnly {
		t.Fatalf("dormant helper mounts escaped its selected environment: %+v", mounts)
	}
	labels := options.Config.Labels
	if labels["io.groundplane.role"] != "postgres-dormant-executor" ||
		labels["io.groundplane.attempt"] != bound.Attempt.ID ||
		labels["io.groundplane.host"] != bound.Attempt.Executor.HostID ||
		labels["io.groundplane.agent-generation"] != "7" ||
		labels["io.groundplane.runtime-input-sha256"] != plan.CandidateInput.SHA256 ||
		labels["io.groundplane.adopted-volume"] != plan.CandidateVolume ||
		labels["io.groundplane.adopted-device"] != "17" ||
		labels["io.groundplane.adopted-inode"] != "29" {
		t.Fatalf("dormant helper launch is missing exact runtime and attempt ownership: %+v", labels)
	}
	bound.Attempt.Number = 1
	bound.Attempt.AssignedAt = time.Now().UTC()
	bound.Attempt.Deadline = request.Deadline
	bound.Attempt.Input = workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	wire, err := workexecution.EncodeAgentAttempt(bound.Attempt)
	if err != nil {
		t.Fatal(err)
	}
	badOwner := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    bound.Attempt.Executor.AgentID,
		Generation: 7,
	}
	assignment := &agentpb.BackingChangeAssignment{Attempt: wire, Plan: []byte("{}")}
	if _, err := executor.ExecutePostgresDormant(t.Context(), root, badOwner, assignment, request.Input.Adopted, ""); err == nil ||
		!strings.Contains(err.Error(), "different host or Agent generation") ||
		len(engine.createCalls) != 0 ||
		len(engine.startIDs) != 0 ||
		len(engine.removeIDs) != 0 {
		t.Fatalf("another Agent's assignment reached the Docker helper lifecycle: %v", err)
	}
}

func TestInterruptedPostgresServingRejectsAStartOperationBeforeDocker(t *testing.T) {
	engine := newFakeEngine(nil)
	executor, err := NewWithEngine(engine, helperImage)
	if err != nil {
		t.Fatal(err)
	}
	_, err = executor.VerifyInterruptedPostgresRestoreLifecycle(
		t.Context(),
		"/var/lib/groundplane/vol",
		workexecution.Identity{},
		&agentpb.BackingChangeAssignment{},
		composehelper.PostgresRestoreLifecycleAuthority{Operation: composehelper.PostgresRestoreStart},
	)
	if err == nil || len(engine.createCalls) != 0 || len(engine.startIDs) != 0 || len(engine.removeIDs) != 0 {
		t.Fatalf("replacement servicing attempted a Docker mutation: %v", err)
	}
}
