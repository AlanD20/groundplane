package agentcontainer

import (
	"context"
	"errors"
	"reflect"
	"testing"

	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/client"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	maintenanceContainerID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	maintenanceImageID     = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// Rationale (TASK-38): Maintenance must start and clean up only the exact
// stopped local Agent inspected after isolation, including after a lost reply.
func TestMaintenanceExistingLifecyclePinsImmutableContainer(t *testing.T) {
	t.Parallel()

	desired := testDesired()
	engine := newMaintenanceEngine(maintenanceInspect(desired, container.StateExited))
	maintenance := &Maintenance{client: engine, volumeRoot: testVolumeRoot}
	existing, err := maintenance.InspectExisting(t.Context(), desired)
	if err != nil {
		t.Fatalf("InspectExisting() error = %v", err)
	}
	if existing.ContainerID() != maintenanceContainerID {
		t.Fatalf("ContainerID() = %q, want %s", existing.ContainerID(), maintenanceContainerID)
	}
	wantReceipt := upgrade.MaintenanceAgent{
		ContainerID:          maintenanceContainerID,
		ImageID:              maintenanceImageID,
		Image:                desired.Image,
		AgentID:              desired.AgentID,
		VolumeRoot:           testVolumeRoot,
		CredentialGeneration: 7,
	}
	if receipt := existing.Receipt(); !reflect.DeepEqual(receipt, wantReceipt) {
		t.Fatalf("Receipt() = %#v, want %#v", receipt, wantReceipt)
	}
	if err := existing.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if !reflect.DeepEqual(engine.inspectCalls, []string{ContainerName, maintenanceContainerID}) ||
		!reflect.DeepEqual(engine.startCalls, []string{maintenanceContainerID}) {
		t.Fatalf("inspect/start calls = %v/%v, want name then immutable id/id", engine.inspectCalls, engine.startCalls)
	}
	if err := existing.Stop(t.Context()); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	if !reflect.DeepEqual(
		engine.inspectCalls,
		[]string{ContainerName, maintenanceContainerID, maintenanceContainerID, maintenanceContainerID},
	) {
		t.Fatalf("inspect calls = %v, want name, pre-start, pre-stop and post-stop immutable id", engine.inspectCalls)
	}
	if !reflect.DeepEqual(engine.stopCalls, []string{maintenanceContainerID}) ||
		len(engine.stopOptions) != 1 || engine.stopOptions[0].Timeout == nil || *engine.stopOptions[0].Timeout != 10 {
		t.Fatalf(
			"stop calls/options = %v/%#v, want exact id and ten-second timeout",
			engine.stopCalls,
			engine.stopOptions,
		)
	}
	if engine.imageInspectCalls != 1 {
		t.Fatalf("image inspect calls = %d, want one local identity proof", engine.imageInspectCalls)
	}
	assertMaintenanceHasNoMutationOrTagEffects(t, engine)
}

// Rationale (TASK-38): An independent restoration process may stop only the
// exact container recorded before repair, without resolving the singleton name.
func TestMaintenanceStopRecordedUsesOnlyImmutableIdentity(t *testing.T) {
	t.Parallel()

	desired := testDesired()
	for _, status := range []container.ContainerState{container.StateRunning, container.StateExited} {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()
			engine := newMaintenanceEngine(maintenanceInspect(desired, status))
			maintenance := &Maintenance{client: engine, volumeRoot: testVolumeRoot}
			receipt := maintenanceReceipt(desired)
			if err := maintenance.StopRecorded(t.Context(), receipt); err != nil {
				t.Fatalf("StopRecorded() error = %v", err)
			}
			wantInspects := []string{maintenanceContainerID}
			wantStops := []string(nil)
			if status == container.StateRunning {
				wantInspects = append(wantInspects, maintenanceContainerID)
				wantStops = []string{maintenanceContainerID}
			}
			if !reflect.DeepEqual(engine.inspectCalls, wantInspects) ||
				!reflect.DeepEqual(engine.stopCalls, wantStops) {
				t.Fatalf(
					"inspect/stop calls = %v/%v, want immutable id only %v/%v",
					engine.inspectCalls,
					engine.stopCalls,
					wantInspects,
					wantStops,
				)
			}
			assertMaintenanceHasNoMutationOrTagEffects(t, engine)
		})
	}
}

// Rationale (TASK-38): A durable receipt cannot be used to stop a replacement
// or a container whose complete recorded ownership, image, or mount policy drifted.
func TestMaintenanceStopRecordedRejectsReceiptAndContainerMismatch(t *testing.T) {
	t.Parallel()

	desired := testDesired()
	tests := []struct {
		name      string
		mutate    func(*upgrade.MaintenanceAgent)
		mutateRun func(*client.ContainerInspectResult)
	}{
		{
			name: "container id",
			mutate: func(receipt *upgrade.MaintenanceAgent) {
				receipt.ContainerID = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
			},
		},
		{
			name: "image id",
			mutate: func(receipt *upgrade.MaintenanceAgent) {
				receipt.ImageID = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
			},
		},
		{
			name: "credential generation",
			mutate: func(receipt *upgrade.MaintenanceAgent) {
				receipt.CredentialGeneration++
			},
		},
		{
			name: "volume root",
			mutate: func(receipt *upgrade.MaintenanceAgent) {
				receipt.VolumeRoot = "/srv/other-groundplane-volumes"
			},
		},
		{
			name: "container ownership",
			mutateRun: func(inspect *client.ContainerInspectResult) {
				inspect.Container.Config.Labels[labelKind] = "workload"
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			inspect := maintenanceInspect(desired, container.StateRunning)
			if test.mutateRun != nil {
				test.mutateRun(&inspect)
			}
			engine := newMaintenanceEngine(inspect)
			maintenance := &Maintenance{client: engine, volumeRoot: testVolumeRoot}
			receipt := maintenanceReceipt(desired)
			if test.mutate != nil {
				test.mutate(&receipt)
			}
			if err := maintenance.StopRecorded(t.Context(), receipt); !errors.Is(
				err,
				errs.New(errs.KindStateConflict, ""),
			) {
				t.Fatalf("StopRecorded() error = %v, want state.conflict", err)
			}
			if len(engine.stopCalls) != 0 {
				t.Fatalf("stop calls = %v, want none", engine.stopCalls)
			}
			for _, target := range engine.inspectCalls {
				if target == ContainerName {
					t.Fatalf("inspect calls = %v, must not resolve the singleton name", engine.inspectCalls)
				}
			}
			assertMaintenanceHasNoMutationOrTagEffects(t, engine)
		})
	}
}

// Rationale (TASK-38): If Docker accepted Start but its reply was lost, the
// original handle must still perform exact-ID cleanup with a fresh context.
func TestMaintenanceStartUnknownOutcomeStillStopsExactContainer(t *testing.T) {
	t.Parallel()

	desired := testDesired()
	engine := newMaintenanceEngine(maintenanceInspect(desired, container.StateExited))
	engine.startErr = context.DeadlineExceeded
	maintenance := &Maintenance{client: engine, volumeRoot: testVolumeRoot}
	existing, err := maintenance.InspectExisting(t.Context(), desired)
	if err != nil {
		t.Fatalf("InspectExisting() error = %v", err)
	}
	if err := existing.Start(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Start() error = %v, want deadline exceeded", err)
	}
	if err := existing.Stop(t.Context()); err != nil {
		t.Fatalf("Stop() after uncertain Start error = %v", err)
	}
	if !reflect.DeepEqual(engine.startCalls, []string{maintenanceContainerID}) ||
		!reflect.DeepEqual(engine.stopCalls, []string{maintenanceContainerID}) {
		t.Fatalf("start/stop calls = %v/%v, want exact immutable id", engine.startCalls, engine.stopCalls)
	}
	assertMaintenanceHasNoMutationOrTagEffects(t, engine)
}

// Rationale (TASK-38): Closing a repair transport after any preflight failure
// must not invoke ordinary Manager.Close and stop a container selected by name.
func TestMaintenanceCloseIsTransportOnly(t *testing.T) {
	t.Parallel()

	daemonErr := errors.New("daemon unavailable")
	engine := newMaintenanceEngine(maintenanceInspect(testDesired(), container.StateExited))
	engine.inspectErr = daemonErr
	maintenance := &Maintenance{client: engine, volumeRoot: testVolumeRoot}
	if _, err := maintenance.InspectExisting(t.Context(), testDesired()); !errors.Is(err, daemonErr) {
		t.Fatalf("InspectExisting() error = %v, want daemon failure", err)
	}
	if err := maintenance.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if engine.closeCalls != 1 || !reflect.DeepEqual(engine.inspectCalls, []string{ContainerName}) ||
		len(engine.stopCalls) != 0 {
		t.Fatalf(
			"close/inspect/stop calls = %d/%v/%v, want 1/name/none",
			engine.closeCalls,
			engine.inspectCalls,
			engine.stopCalls,
		)
	}
	assertMaintenanceHasNoMutationOrTagEffects(t, engine)
}

// Rationale (TASK-38): Maintenance cannot adopt a missing, running, or drifted
// singleton because its ordinary owner is deliberately unavailable.
func TestMaintenanceInspectExistingRejectsUnsafeStateWithoutEffects(t *testing.T) {
	t.Parallel()

	desired := testDesired()
	drifted := maintenanceInspect(desired, container.StateExited)
	drifted.Container.Config.Labels[labelAgentID] = "agt_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	wrongImage := maintenanceInspect(desired, container.StateExited)
	wrongImage.Container.Image = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	tests := []struct {
		name    string
		inspect client.ContainerInspectResult
		err     error
	}{
		{name: "missing", err: containerderrdefs.ErrNotFound},
		{name: "running", inspect: maintenanceInspect(desired, container.StateRunning)},
		{name: "paused", inspect: maintenanceInspect(desired, container.StatePaused)},
		{name: "restarting", inspect: maintenanceInspect(desired, container.StateRestarting)},
		{name: "removing", inspect: maintenanceInspect(desired, container.StateRemoving)},
		{name: "dead", inspect: maintenanceInspect(desired, container.StateDead)},
		{name: "ownership drift", inspect: drifted},
		{name: "actual image drift", inspect: wrongImage},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			engine := newMaintenanceEngine(test.inspect)
			engine.inspectErr = test.err
			_, err := (&Maintenance{client: engine, volumeRoot: testVolumeRoot}).InspectExisting(t.Context(), desired)
			if !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
				t.Fatalf("InspectExisting() error = %v, want state.conflict", err)
			}
			if !reflect.DeepEqual(engine.inspectCalls, []string{ContainerName}) {
				t.Fatalf("inspect calls = %v, want singleton name", engine.inspectCalls)
			}
			assertMaintenanceHasNoMutationOrTagEffects(t, engine)
		})
	}
}

// Rationale (TASK-38): A name replacement between inspection and Start must
// not retarget the authorized effect at the replacement container.
func TestMaintenanceStartRefusesDisappearedImmutableContainer(t *testing.T) {
	t.Parallel()

	engine := newMaintenanceEngine(maintenanceInspect(testDesired(), container.StateExited))
	maintenance := &Maintenance{client: engine, volumeRoot: testVolumeRoot}
	existing, err := maintenance.InspectExisting(t.Context(), testDesired())
	if err != nil {
		t.Fatalf("InspectExisting() error = %v", err)
	}
	engine.inspectErrByTarget[maintenanceContainerID] = containerderrdefs.ErrNotFound
	if err := existing.Start(t.Context()); !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
		t.Fatalf("Start() error = %v, want state.conflict", err)
	}
	if len(engine.startCalls) != 0 {
		t.Fatalf("start calls = %v, want none", engine.startCalls)
	}
	inspectCalls := len(engine.inspectCalls)
	if err := existing.Stop(t.Context()); err != nil {
		t.Fatalf("Stop() after rejected Start error = %v", err)
	}
	if len(engine.inspectCalls) != inspectCalls || len(engine.stopCalls) != 0 {
		t.Fatalf("deferred Stop after rejected Start called inspect/stop: %v/%v", engine.inspectCalls, engine.stopCalls)
	}
	assertMaintenanceHasNoMutationOrTagEffects(t, engine)
}

// Rationale (TASK-38): Deferred cleanup after an uncertain Start must refuse
// to stop a container whose recorded Agent ownership no longer matches.
func TestMaintenanceStopRefusesOwnershipLoss(t *testing.T) {
	t.Parallel()

	engine := newMaintenanceEngine(maintenanceInspect(testDesired(), container.StateExited))
	maintenance := &Maintenance{client: engine, volumeRoot: testVolumeRoot}
	existing, err := maintenance.InspectExisting(t.Context(), testDesired())
	if err != nil {
		t.Fatalf("InspectExisting() error = %v", err)
	}
	if err := existing.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	engine.inspect.Container.Config.Labels[labelKind] = "workload"
	if err := existing.Stop(t.Context()); !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
		t.Fatalf("Stop() error = %v, want state.conflict", err)
	}
	if len(engine.stopCalls) != 0 {
		t.Fatalf("stop calls = %v, want none", engine.stopCalls)
	}
	assertMaintenanceHasNoMutationOrTagEffects(t, engine)
}

// Rationale (TASK-38): A successful Docker stop reply is not accepted until a
// fresh immutable-ID inspection proves the Agent is cleanly stopped.
func TestMaintenanceStopRequiresPositiveStoppedReadback(t *testing.T) {
	t.Parallel()

	engine := newMaintenanceEngine(maintenanceInspect(testDesired(), container.StateExited))
	maintenance := &Maintenance{client: engine, volumeRoot: testVolumeRoot}
	existing, err := maintenance.InspectExisting(t.Context(), testDesired())
	if err != nil {
		t.Fatalf("InspectExisting() error = %v", err)
	}
	if err := existing.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	engine.stopLeavesRunning = true
	if err := existing.Stop(t.Context()); !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
		t.Fatalf("Stop() error = %v, want state.conflict", err)
	}
	if !reflect.DeepEqual(engine.stopCalls, []string{maintenanceContainerID}) ||
		len(engine.inspectCalls) != 4 {
		t.Fatalf(
			"stop/inspect calls = %v/%v, want exact stop plus post-stop readback",
			engine.stopCalls,
			engine.inspectCalls,
		)
	}
	assertMaintenanceHasNoMutationOrTagEffects(t, engine)
}

func assertMaintenanceHasNoMutationOrTagEffects(t *testing.T, engine *maintenanceEngine) {
	t.Helper()
	if engine.imageTagCalls != 0 || engine.createCalls != 0 || engine.removeCalls != 0 {
		t.Fatalf(
			"image-tag/create/remove calls = %d/%d/%d, want none",
			engine.imageTagCalls,
			engine.createCalls,
			engine.removeCalls,
		)
	}
}

type maintenanceEngine struct {
	inspect            client.ContainerInspectResult
	inspectErr         error
	inspectErrByTarget map[string]error
	inspectCalls       []string
	startCalls         []string
	startErr           error
	stopCalls          []string
	stopOptions        []client.ContainerStopOptions
	imageInspectCalls  int
	imageTagCalls      int
	createCalls        int
	removeCalls        int
	closeCalls         int
	stopLeavesRunning  bool
}

func newMaintenanceEngine(inspect client.ContainerInspectResult) *maintenanceEngine {
	return &maintenanceEngine{
		inspect:            inspect,
		inspectErrByTarget: map[string]error{},
	}
}

func maintenanceInspect(desired Desired, status container.ContainerState) client.ContainerInspectResult {
	result := matchingInspect(desired, status == container.StateRunning)
	result.Container.ID = maintenanceContainerID
	result.Container.Name = "/" + ContainerName
	result.Container.Image = maintenanceImageID
	result.Container.State.Status = status
	result.Container.State.Paused = status == container.StatePaused
	result.Container.State.Restarting = status == container.StateRestarting
	result.Container.State.Dead = status == container.StateDead
	return result
}

func (engine *maintenanceEngine) ContainerInspect(
	_ context.Context,
	target string,
	_ client.ContainerInspectOptions,
) (client.ContainerInspectResult, error) {
	engine.inspectCalls = append(engine.inspectCalls, target)
	if err := engine.inspectErrByTarget[target]; err != nil {
		return client.ContainerInspectResult{}, err
	}
	return engine.inspect, engine.inspectErr
}

func (engine *maintenanceEngine) ContainerStart(
	_ context.Context,
	target string,
	_ client.ContainerStartOptions,
) (client.ContainerStartResult, error) {
	engine.startCalls = append(engine.startCalls, target)
	if engine.inspect.Container.State != nil {
		engine.inspect.Container.State.Running = true
		engine.inspect.Container.State.Status = container.StateRunning
	}
	return client.ContainerStartResult{}, engine.startErr
}

func (engine *maintenanceEngine) ContainerStop(
	_ context.Context,
	target string,
	options client.ContainerStopOptions,
) (client.ContainerStopResult, error) {
	engine.stopCalls = append(engine.stopCalls, target)
	engine.stopOptions = append(engine.stopOptions, options)
	if engine.inspect.Container.State != nil && !engine.stopLeavesRunning {
		engine.inspect.Container.State.Running = false
		engine.inspect.Container.State.Status = container.StateExited
	}
	return client.ContainerStopResult{}, nil
}

func (engine *maintenanceEngine) ImageInspect(
	context.Context,
	string,
	...client.ImageInspectOption,
) (client.ImageInspectResult, error) {
	engine.imageInspectCalls++
	return client.ImageInspectResult{InspectResponse: image.InspectResponse{ID: maintenanceImageID}}, nil
}

func (engine *maintenanceEngine) ImageTag(
	context.Context,
	client.ImageTagOptions,
) (client.ImageTagResult, error) {
	engine.imageTagCalls++
	return client.ImageTagResult{}, nil
}

func (engine *maintenanceEngine) ContainerCreate(
	context.Context,
	client.ContainerCreateOptions,
) (client.ContainerCreateResult, error) {
	engine.createCalls++
	return client.ContainerCreateResult{}, nil
}

func (engine *maintenanceEngine) ContainerRemove(
	context.Context,
	string,
	client.ContainerRemoveOptions,
) (client.ContainerRemoveResult, error) {
	engine.removeCalls++
	return client.ContainerRemoveResult{}, nil
}

func (engine *maintenanceEngine) Close() error {
	engine.closeCalls++
	return nil
}

var _ engineClient = (*maintenanceEngine)(nil)

func maintenanceReceipt(desired Desired) upgrade.MaintenanceAgent {
	return upgrade.MaintenanceAgent{
		ContainerID:          maintenanceContainerID,
		ImageID:              maintenanceImageID,
		Image:                desired.Image,
		AgentID:              desired.AgentID,
		VolumeRoot:           testVolumeRoot,
		CredentialGeneration: 7,
	}
}
