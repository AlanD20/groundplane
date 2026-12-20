package backingfence

import (
	"context"
	"errors"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/volume"
	"github.com/moby/moby/client"
)

// QA BAK-24. Lost Docker replies after either mutation must converge through
// observation of the exact old runtime, without using a second effect.
func TestFenceUsesDurableActionsAndReconcilesLostReplies(t *testing.T) {
	for _, engineType := range []Engine{Postgres, MySQL} {
		t.Run(string(engineType), func(t *testing.T) {
			executor, engine, expected := fixture(t, engineType)
			engine.updateError, engine.stopError = errors.New("lost update response"), errors.New("lost stop response")
			observed, err := executor.Fence(t.Context(), expected, engine.record)
			if err != nil || !observed.Fenced() || observed.Status != Exited ||
				!observed.StartedAt.Equal(expected.StartedAt) {
				t.Fatalf("fence = %+v, %v", observed, err)
			}
			if !slices.Equal(
				engine.actions,
				[]string{"record: disable_restart", "disable_restart", "record: request_shutdown", "request_shutdown"},
			) {
				t.Fatalf("fence issued unexpected activity: %v", engine.actions)
			}
			reconciled, err := executor.Fence(t.Context(), expected, engine.record)
			if err != nil || !reconciled.Fenced() || len(engine.actions) != 4 {
				t.Fatalf("replay repeated a finished mutation: %+v, %v, %v", reconciled, err, engine.actions)
			}
		})
	}
}

// QA BAK-24. Fence denial or changed ownership after approval must leave the
// container untouched, even when a name could identify another occupant.
func TestFenceRefusesMutationWithoutAdmissionAndExactOwnership(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*fakeDocker, *Target)
	}{
		{"denied admission", func(engine *fakeDocker, _ *Target) { engine.denied = DisableRestart }},
		{"image changed", func(engine *fakeDocker, _ *Target) { engine.container.Image = "sha256:" + strings.Repeat("d", 64) }},
		{"owner changed", func(engine *fakeDocker, _ *Target) {
			engine.container.Config.Labels["com.groundplane.plan-id"] = "foreign"
		}},
		{"start changed after approval", func(engine *fakeDocker, target *Target) {
			engine.afterRecord = func() { engine.container.State.StartedAt = target.StartedAt.Add(time.Second).Format(time.RFC3339Nano) }
		}},
		{"wrong data mount", func(engine *fakeDocker, _ *Target) { engine.container.Mounts[0].Name = "wrong" }},
		{"wrong data path", func(engine *fakeDocker, _ *Target) { engine.volume.Options["device"] += "-elsewhere" }},
		{"unknown restart policy", func(engine *fakeDocker, _ *Target) { engine.container.HostConfig.RestartPolicy.Name = "unknown" }},
		{"short container identity", func(_ *fakeDocker, target *Target) { target.ContainerID = target.ContainerID[:12] }},
	} {
		t.Run(test.name, func(t *testing.T) {
			executor, engine, target := fixture(t, MySQL)
			test.mutate(engine, &target)
			observed, err := executor.Fence(t.Context(), target, engine.record)
			if err == nil || observed.Fenced() || slices.Contains(engine.actions, string(DisableRestart)) ||
				slices.Contains(engine.actions, string(RequestShutdown)) {
				t.Fatalf("unapproved or changed container was mutated: %+v, %v, %v", observed, err, engine.actions)
			}
		})
	}
}

// QA BAK-24. Exited with an enabled policy and a lost, unobserved shutdown are
// both unsafe. Once observed, no new mutation is needed to reconcile them.
func TestInspectRequiresRestartSafeStateAndReadback(t *testing.T) {
	executor, engine, target := fixture(t, MySQL)
	engine.finishStop()
	observed, err := executor.Inspect(t.Context(), target)
	if err != nil || observed.Status != Exited || observed.Fenced() {
		t.Fatalf("restart-enabled exit was trusted: %+v, %v", observed, err)
	}
	observed, err = executor.Fence(t.Context(), target, engine.record)
	if err != nil || !observed.Fenced() ||
		!slices.Equal(engine.actions, []string{"record: disable_restart", "disable_restart"}) {
		t.Fatalf(
			"already stopped incarnation was not fenced through restart policy only: %+v, %v, %v",
			observed,
			err,
			engine.actions,
		)
	}

	executor, engine, target = fixture(t, Postgres)
	engine.leaveRunning, engine.stopError = true, errors.New("shutdown response unknown")
	observed, err = executor.Fence(t.Context(), target, engine.record)
	if err == nil || observed.Fenced() {
		t.Fatalf("unobserved exit was trusted: %+v, %v", observed, err)
	}
	engine.finishStop()
	observed, err = executor.Inspect(t.Context(), target)
	if err != nil || !observed.Fenced() || len(engine.actions) != 4 {
		t.Fatalf("reconciliation issued another shutdown: %+v, %v, %v", observed, err, engine.actions)
	}
}

func TestFenceDoesNotStopAfterShutdownAdmissionIsDenied(t *testing.T) {
	executor, engine, target := fixture(t, MySQL)
	engine.denied = RequestShutdown
	if observed, err := executor.Fence(t.Context(), target, engine.record); err == nil || observed.Fenced() ||
		!slices.Equal(
			engine.actions,
			[]string{"record: disable_restart", "disable_restart", "record: request_shutdown"},
		) {
		t.Fatalf("shutdown bypassed durable admission: %+v, %v, %v", observed, err, engine.actions)
	}
	observed, err := executor.Inspect(t.Context(), target)
	if err != nil || observed.Status != Running || !observed.RestartDisabled || observed.Fenced() {
		t.Fatalf("denied shutdown changed the running state: %+v, %v", observed, err)
	}
}

// QA BAK-22/24. Absence of one exact container can be positively observed;
// an inconclusive Docker read cannot authorize progression past the fence.
func TestFenceDistinguishesExactAbsenceFromAnInconclusiveRead(t *testing.T) {
	executor, engine, target := fixture(t, Postgres)
	engine.inspectError = errors.New("daemon inaccessible")
	observed, err := executor.Fence(t.Context(), target, engine.record)
	if err == nil || observed.Fenced() || len(engine.actions) != 0 {
		t.Fatalf("unknown daemon response was treated as absence: %+v, %v, %v", observed, err, engine.actions)
	}
	engine.inspectError = errdefs.ErrNotFound
	observed, err = executor.Fence(t.Context(), target, engine.record)
	if err != nil || !observed.Fenced() || observed.Status != Absent || len(engine.actions) != 0 {
		t.Fatalf("exact captured absence was not reconciled: %+v, %v, %v", observed, err, engine.actions)
	}
}

type fakeDocker struct {
	t                         *testing.T
	target                    Target
	container                 container.InspectResponse
	volume                    volume.Volume
	actions                   []string
	inspectError, updateError error
	stopError                 error
	leaveRunning              bool
	denied                    Action
	afterRecord               func()
}

func (engine *fakeDocker) record(_ context.Context, action Action, target Target) error {
	engine.t.Helper()
	if target != engine.target {
		engine.t.Fatal("recorder received a different target")
	}
	engine.actions = append(engine.actions, "record: "+string(action))
	if engine.denied == action {
		return errors.New("checkpoint denied")
	}
	if engine.afterRecord != nil {
		engine.afterRecord()
	}
	return nil
}

func (engine *fakeDocker) ContainerInspect(
	_ context.Context,
	id string,
	_ client.ContainerInspectOptions,
) (client.ContainerInspectResult, error) {
	engine.requireID(id)
	return client.ContainerInspectResult{Container: engine.container}, engine.inspectError
}

func (engine *fakeDocker) VolumeInspect(
	_ context.Context,
	name string,
	_ client.VolumeInspectOptions,
) (client.VolumeInspectResult, error) {
	engine.t.Helper()
	if name != engine.volume.Name {
		engine.t.Fatalf("unexpected volume inspection: %s", name)
	}
	return client.VolumeInspectResult{Volume: engine.volume}, nil
}

func (engine *fakeDocker) ContainerUpdate(
	_ context.Context,
	id string,
	options client.ContainerUpdateOptions,
) (client.ContainerUpdateResult, error) {
	engine.requireID(id)
	engine.requireAdmission(DisableRestart)
	if options.RestartPolicy == nil ||
		*options.RestartPolicy != (container.RestartPolicy{Name: container.RestartPolicyDisabled}) ||
		options.Resources != nil {
		engine.t.Fatalf("unexpected container update: %+v", options)
	}
	engine.container.HostConfig.RestartPolicy = *options.RestartPolicy
	return client.ContainerUpdateResult{}, engine.updateError
}

func (engine *fakeDocker) ContainerStop(
	_ context.Context,
	id string,
	options client.ContainerStopOptions,
) (client.ContainerStopResult, error) {
	engine.requireID(id)
	engine.requireAdmission(RequestShutdown)
	wantSignal := "SIGTERM"
	if engine.target.Engine == Postgres {
		wantSignal = "SIGINT"
	}
	if options.Timeout == nil || *options.Timeout != -1 || options.Signal != wantSignal ||
		engine.container.HostConfig.RestartPolicy.Name != container.RestartPolicyDisabled {
		engine.t.Fatalf("shutdown did not use graceful, restart-disabled options: %+v", options)
	}
	if !engine.leaveRunning {
		engine.finishStop()
	}
	return client.ContainerStopResult{}, engine.stopError
}

func (engine *fakeDocker) finishStop() {
	engine.container.State.Status, engine.container.State.Running, engine.container.State.Pid = container.StateExited, false, 0
	engine.container.State.FinishedAt = engine.target.StartedAt.Add(time.Second).Format(time.RFC3339Nano)
}

func (engine *fakeDocker) requireID(id string) {
	engine.t.Helper()
	if id != engine.target.ContainerID {
		engine.t.Fatalf("operation used a name or replacement ID: %s", id)
	}
}

func (engine *fakeDocker) requireAdmission(action Action) {
	engine.t.Helper()
	if len(engine.actions) == 0 || engine.actions[len(engine.actions)-1] != "record: "+string(action) {
		engine.t.Fatalf("mutation ran before durable admission: %s", action)
	}
	engine.actions = append(engine.actions, string(action))
}

func (*fakeDocker) Close() error { return nil }

func fixture(t *testing.T, engineType Engine) (*Executor, *fakeDocker, Target) {
	t.Helper()
	const root = environmentpath.DefaultVolumeRoot
	timestamp := time.Date(2026, 12, 6, 12, 30, 0, 123456789, time.UTC)
	target := Target{
		Engine: engineType, ContainerID: strings.Repeat("a", 64), ImageID: "sha256:" + strings.Repeat("b", 64), StartedAt: timestamp,
		ProjectID: ids.NewAt(
			ids.KindProject,
			timestamp,
			1,
		), EnvironmentID: ids.NewAt(ids.KindEnvironment, timestamp, 2),
		ServiceID: ids.NewAt(ids.KindService, timestamp, 3), ComposeName: string(engineType),
		AppliedPlanID: ids.NewAt(ids.KindPlan, timestamp, 4), RenderGeneration: 7,
		DataVolumeID: ids.NewAt(
			ids.KindVolume,
			timestamp,
			5,
		), DataVolumeKey: "data", RestartPolicy: RestartPolicy{Name: "unless-stopped"},
	}
	volumeName := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	volumeSource := "/var/lib/docker/volumes/" + volumeName + "/_data"
	labels := func(kind string) map[string]string {
		return map[string]string{
			"com.groundplane.kind": kind, "com.groundplane.managed": "true", "com.groundplane.project-id": target.ProjectID,
			"com.groundplane.environment-id": target.EnvironmentID, "com.docker.compose.project": "gp-" + strings.ToLower(target.EnvironmentID),
		}
	}
	serviceLabels := labels("service")
	serviceLabels["com.docker.compose.service"] = target.ComposeName
	serviceLabels["com.groundplane.service-id"] = target.ServiceID
	serviceLabels["com.groundplane.plan-id"] = target.AppliedPlanID
	serviceLabels["com.groundplane.render-generation"] = strconv.FormatUint(target.RenderGeneration, 10)
	volumeLabels := labels("volume")
	volumeLabels["com.docker.compose.volume"] = target.DataVolumeKey
	engine := &fakeDocker{
		t: t, target: target,
		container: container.InspectResponse{
			ID: target.ContainerID, Image: target.ImageID, Config: &container.Config{Labels: serviceLabels},
			State: &container.State{
				Status:    container.StateRunning,
				Running:   true,
				Pid:       42,
				StartedAt: target.StartedAt.Format(time.RFC3339Nano),
			},
			HostConfig: &container.HostConfig{RestartPolicy: dockerRestartPolicy(target.RestartPolicy)},
			Mounts: []container.MountPoint{
				{
					Name:        volumeName,
					Type:        mount.TypeVolume,
					Source:      volumeSource,
					Destination: engineType.DataPath(),
					Driver:      "local",
					RW:          true,
				},
			},
		},
		volume: volume.Volume{
			Name:       volumeName,
			Driver:     "local",
			Scope:      "local",
			Mountpoint: volumeSource,
			Labels:     volumeLabels,
			Options: map[string]string{
				"type":   "none",
				"o":      "bind",
				"device": path.Join(root, "platform", target.ProjectID, target.EnvironmentID, target.DataVolumeKey),
			},
		},
	}
	return &Executor{docker: engine, volumeRoot: root}, engine, target
}
