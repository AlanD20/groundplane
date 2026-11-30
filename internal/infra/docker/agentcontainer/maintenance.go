package agentcontainer

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"

	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Maintenance owns a Docker transport for a bounded repair worker. Unlike the
// ordinary Manager, Close never reconciles or stops the singleton by name.
type Maintenance struct {
	client     engineClient
	volumeRoot string
}

// Existing retains the immutable identity of the stopped local Agent that was
// inspected after the ordinary Controller and Agent were isolated.
type Existing struct {
	maintenance *Maintenance
	desired     Desired
	containerID string
	imageID     string
	generation  uint64
	startTried  atomic.Bool
}

// NewMaintenance connects a repair worker to the local Docker Engine without
// selecting, pulling, creating, removing, starting, or stopping a container.
func NewMaintenance(ctx context.Context, volumeRoot string) (*Maintenance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return nil, err
	}
	engine, err := client.New(client.WithHost(dockerHost))
	if err != nil {
		return nil, errs.Wrap(
			errs.KindInternal,
			fmt.Errorf("agent container: create maintenance Docker client: %w", err),
		)
	}
	return &Maintenance{client: engine, volumeRoot: volumeRoot}, nil
}

// Close releases only the repair worker's Docker transport. Container cleanup
// belongs to the exact Existing handle and remains safe after an uncertain Start.
func (maintenance *Maintenance) Close() error {
	if maintenance == nil || maintenance.client == nil {
		return errs.New(errs.KindInternal, "agent container: maintenance Docker client is required")
	}
	if err := maintenance.client.Close(); err != nil {
		return errs.Wrap(
			errs.KindInternal,
			fmt.Errorf("agent container: close maintenance Docker client: %w", err),
		)
	}
	return nil
}

// InspectExisting selects the singleton by its fixed name once, then returns a
// handle pinned to Docker's immutable container ID. It accepts only the complete
// existing Agent policy and a stopped runtime; it never adopts a partial spec.
func (maintenance *Maintenance) InspectExisting(ctx context.Context, desired Desired) (*Existing, error) {
	if err := validateDesired(desired); err != nil {
		return nil, err
	}
	if err := maintenance.validate(ctx); err != nil {
		return nil, err
	}
	result, err := maintenance.client.ContainerInspect(ctx, ContainerName, client.ContainerInspectOptions{})
	if containerderrdefs.IsNotFound(err) {
		return nil, existingChanged("the local Agent container is missing")
	}
	if err != nil {
		return nil, operationError(ctx, "inspect existing maintenance container", err)
	}
	state, err := maintenance.requireExact(result.Container, desired, "", "")
	if err != nil {
		return nil, err
	}
	if !cleanStopped(result.Container.State) {
		return nil, existingChanged("the inspected local Agent is not cleanly stopped")
	}
	image, err := maintenance.client.ImageInspect(ctx, desired.Image)
	if containerderrdefs.IsNotFound(err) {
		return nil, existingChanged("the recorded local Agent image is unavailable")
	}
	if err != nil {
		return nil, operationError(ctx, "inspect existing maintenance image", err)
	}
	if image.ID == "" {
		return nil, errs.New(errs.KindInternal, "agent container: Docker returned an empty Agent image id")
	}
	if result.Container.Image != image.ID {
		return nil, existingChanged("the inspected local Agent uses a different image")
	}
	generation, err := strconv.ParseUint(desired.Generation, 10, 64)
	if err != nil {
		return nil, errs.Wrap(
			errs.KindInternal,
			fmt.Errorf("agent container: parse validated maintenance Agent generation: %w", err),
		)
	}
	return &Existing{
		maintenance: maintenance,
		desired:     desired,
		containerID: state.ID,
		imageID:     image.ID,
		generation:  generation,
	}, nil
}

// ContainerID returns the immutable Docker identity captured by InspectExisting.
func (existing *Existing) ContainerID() string {
	if existing == nil {
		return ""
	}
	return existing.containerID
}

// Receipt returns the durable identity needed by a later independent restorer.
// It contains no credential material and authorizes only this exact container.
func (existing *Existing) Receipt() upgrade.MaintenanceAgent {
	if existing == nil || existing.maintenance == nil {
		return upgrade.MaintenanceAgent{}
	}
	return upgrade.MaintenanceAgent{
		ContainerID:          existing.containerID,
		ImageID:              existing.imageID,
		Image:                existing.desired.Image,
		AgentID:              existing.desired.AgentID,
		VolumeRoot:           existing.maintenance.volumeRoot,
		CredentialGeneration: existing.generation,
	}
}

// Start revalidates the exact stopped container and starts only its immutable ID.
func (existing *Existing) Start(ctx context.Context) error {
	if err := existing.validate(ctx); err != nil {
		return err
	}
	inspect, _, err := existing.inspectExact(ctx)
	if err != nil {
		return err
	}
	if !cleanStopped(inspect.State) {
		return existingChanged("the inspected local Agent is no longer cleanly stopped")
	}
	existing.startTried.Store(true)
	if _, err := existing.maintenance.client.ContainerStart(
		ctx,
		existing.containerID,
		client.ContainerStartOptions{},
	); err != nil {
		if containerderrdefs.IsNotFound(err) {
			return existingChanged("the inspected local Agent disappeared before start")
		}
		return operationError(ctx, "start existing maintenance container", err)
	}
	return nil
}

// Stop is safe to defer before Start. It stops only the captured immutable ID
// while that container still has the exact inspected Agent ownership and spec.
func (existing *Existing) Stop(ctx context.Context) error {
	if err := existing.validate(ctx); err != nil {
		return err
	}
	if !existing.startTried.Load() {
		return nil
	}
	return existing.maintenance.stopExact(
		ctx,
		existing.desired,
		existing.containerID,
		existing.imageID,
	)
}

// StopRecorded restores the stopped boundary after the repair worker that
// started the Agent has exited. It never resolves the singleton by name: the
// durable receipt's immutable container ID is the only Docker lookup target.
func (maintenance *Maintenance) StopRecorded(ctx context.Context, receipt upgrade.MaintenanceAgent) error {
	if err := receipt.Validate(); err != nil {
		return err
	}
	if err := maintenance.validate(ctx); err != nil {
		return err
	}
	if maintenance.volumeRoot != receipt.VolumeRoot {
		return existingChanged("the recorded local Agent volume root changed")
	}
	desired := Desired{
		Image:      receipt.Image,
		AgentID:    receipt.AgentID,
		Generation: strconv.FormatUint(receipt.CredentialGeneration, 10),
	}
	if err := validateDesired(desired); err != nil {
		return err
	}
	return maintenance.stopExact(ctx, desired, receipt.ContainerID, receipt.ImageID)
}

func (maintenance *Maintenance) validate(ctx context.Context) error {
	if maintenance == nil || maintenance.client == nil {
		return errs.New(errs.KindInternal, "agent container: maintenance Docker client is required")
	}
	return ctx.Err()
}

func (existing *Existing) validate(ctx context.Context) error {
	if existing == nil || existing.maintenance == nil || existing.containerID == "" || existing.imageID == "" {
		return errs.New(errs.KindInternal, "agent container: existing maintenance handle is required")
	}
	if err := validateDesired(existing.desired); err != nil {
		return err
	}
	return existing.maintenance.validate(ctx)
}

func (existing *Existing) inspectExact(ctx context.Context) (container.InspectResponse, State, error) {
	return existing.maintenance.inspectExact(
		ctx,
		existing.desired,
		existing.containerID,
		existing.imageID,
	)
}

func (maintenance *Maintenance) inspectExact(
	ctx context.Context,
	desired Desired,
	containerID string,
	imageID string,
) (container.InspectResponse, State, error) {
	result, err := maintenance.client.ContainerInspect(
		ctx,
		containerID,
		client.ContainerInspectOptions{},
	)
	if containerderrdefs.IsNotFound(err) {
		return container.InspectResponse{}, State{}, existingChanged("the inspected local Agent no longer exists")
	}
	if err != nil {
		return container.InspectResponse{}, State{}, operationError(
			ctx,
			"reinspect existing maintenance container",
			err,
		)
	}
	state, err := maintenance.requireExact(
		result.Container,
		desired,
		containerID,
		imageID,
	)
	return result.Container, state, err
}

func (maintenance *Maintenance) stopExact(
	ctx context.Context,
	desired Desired,
	containerID string,
	imageID string,
) error {
	inspect, _, err := maintenance.inspectExact(ctx, desired, containerID, imageID)
	if err != nil {
		return err
	}
	if cleanStopped(inspect.State) {
		return nil
	}
	if !cleanRunning(inspect.State) {
		return existingChanged("the started local Agent is not in a stoppable running state")
	}
	timeout := 10
	if _, err := maintenance.client.ContainerStop(
		ctx,
		containerID,
		client.ContainerStopOptions{Timeout: &timeout},
	); err != nil {
		if containerderrdefs.IsNotFound(err) {
			return existingChanged("the started local Agent disappeared before stop")
		}
		return operationError(ctx, "stop existing maintenance container", err)
	}
	stopped, _, err := maintenance.inspectExact(ctx, desired, containerID, imageID)
	if err != nil {
		return err
	}
	if !cleanStopped(stopped.State) {
		return existingChanged("the local Agent did not reach a clean stopped state")
	}
	return nil
}

func (maintenance *Maintenance) requireExact(
	inspect container.InspectResponse,
	desired Desired,
	expectedID string,
	expectedImageID string,
) (State, error) {
	state := stateFromInspect(inspect)
	if !validContainerID(state.ID) {
		return State{}, errs.New(
			errs.KindStateConflict,
			"agent container: Docker returned an invalid inspected container id",
		)
	}
	if expectedID != "" && state.ID != expectedID {
		return State{}, existingChanged("the inspected local Agent identity changed")
	}
	if inspect.Name != "/"+ContainerName {
		return State{}, existingChanged("the inspected local Agent no longer owns its singleton name")
	}
	manager := Manager{client: maintenance.client, volumeRoot: maintenance.volumeRoot}
	if !manager.matchesDesired(inspect, desired) {
		return State{}, existingChanged("the inspected local Agent does not match its recorded ownership and spec")
	}
	if expectedImageID != "" && inspect.Image != expectedImageID {
		return State{}, existingChanged("the inspected local Agent image identity changed")
	}
	return state, nil
}

func cleanStopped(state *container.State) bool {
	if state == nil || state.Running || state.Paused || state.Restarting || state.Dead {
		return false
	}
	return state.Status == container.StateCreated || state.Status == container.StateExited
}

func cleanRunning(state *container.State) bool {
	return state != nil && state.Status == container.StateRunning && state.Running &&
		!state.Paused && !state.Restarting && !state.Dead
}

func validContainerID(id string) bool {
	if len(id) != 64 {
		return false
	}
	for _, character := range id {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func existingChanged(message string) error {
	return errs.New(errs.KindStateConflict, "agent container: "+message)
}
