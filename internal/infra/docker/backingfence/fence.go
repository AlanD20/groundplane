// Package backingfence proves exclusion of an exact prior database container
// by disabling its Docker restart policy and waiting for graceful shutdown.
package backingfence

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

const (
	dockerHost = "unix:///var/run/docker.sock"
	fenceLimit = 2 * time.Minute
)

type Engine = backingchange.DatabaseEngine

const (
	Postgres = backingchange.Postgres
	MySQL    = backingchange.MySQL
)

// Target is the exact applied predecessor sealed by the reviewed operation.
// The original restart policy remains in this record for an authorized retry
// or rollback. The executor never restores that policy or starts a container.
type Target = backingchange.FenceTarget

type RestartPolicy = backingchange.RestartPolicy

type Action string

const (
	DisableRestart  Action = "disable_restart"
	RequestShutdown Action = "request_shutdown"
)

// RecordMutation must durably admit the action for this exact target before
// returning success. If an earlier action is unresolved and may still be in
// flight, keep it under its original checkpoint and use Inspect to reconcile.
type RecordMutation func(context.Context, Action, Target) error

type Status string

const (
	Absent  Status = "absent"
	Running Status = "running"
	Exited  Status = "exited"
)

type Observation struct {
	ContainerID     string    `json:"container_id"`
	Status          Status    `json:"status"`
	RestartDisabled bool      `json:"restart_disabled"`
	StartedAt       time.Time `json:"started_at"`
	FinishedAt      time.Time `json:"finished_at"`
	ExitCode        int       `json:"exit_code"`
}

// Fenced proves only the selected container is incapable of writes. A caller
// must hold the backing runtime's lifecycle claim and independently prove no
// stale routing or replacement owner can bypass this exact-container fence.
// ExitCode is separate evidence from the runtime fence and does not prove a
// database consistency boundary or replication position.
func (observation Observation) Fenced() bool {
	return lowerHexID(observation.ContainerID) &&
		(observation.Status == Absent || observation.Status == Exited && observation.RestartDisabled &&
			!observation.StartedAt.IsZero() && !observation.FinishedAt.Before(observation.StartedAt))
}

type dockerEngine interface {
	ContainerInspect(context.Context, string, client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerList(context.Context, client.ContainerListOptions) (client.ContainerListResult, error)
	NetworkInspect(context.Context, string, client.NetworkInspectOptions) (client.NetworkInspectResult, error)
	VolumeInspect(context.Context, string, client.VolumeInspectOptions) (client.VolumeInspectResult, error)
	VolumeList(context.Context, client.VolumeListOptions) (client.VolumeListResult, error)
	ContainerUpdate(context.Context, string, client.ContainerUpdateOptions) (client.ContainerUpdateResult, error)
	ContainerStop(context.Context, string, client.ContainerStopOptions) (client.ContainerStopResult, error)
	Close() error
}

type Executor struct {
	docker     dockerEngine
	volumeRoot string
}

func New(volumeRoot string) (*Executor, error) {
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return nil, err
	}
	docker, err := client.New(client.WithHost(dockerHost))
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return &Executor{docker: docker, volumeRoot: volumeRoot}, nil
}

func (executor *Executor) Close() error { return executor.docker.Close() }

// Fence never discovers or mutates a replacement occupant. Each action is
// followed by readback of the exact target, including if its response was lost.
func (executor *Executor) Fence(ctx context.Context, target Target, record RecordMutation) (Observation, error) {
	if ctx == nil || record == nil {
		return Observation{}, errs.New(
			errs.KindValidationFailed,
			"database fence requires an execution context and durable action recorder",
		)
	}
	ctx, cancel := context.WithTimeout(ctx, fenceLimit)
	defer cancel()
	observed, err := executor.Inspect(ctx, target)
	if err != nil || observed.Fenced() {
		return observed, err
	}
	if !observed.RestartDisabled {
		if err := record(ctx, DisableRestart, target); err != nil {
			return Observation{}, err
		}
		// A checkpoint can outlast the process we originally inspected.
		observed, err = executor.Inspect(ctx, target)
		if err != nil || observed.Fenced() {
			return observed, err
		}
		if !observed.RestartDisabled {
			policy := container.RestartPolicy{Name: container.RestartPolicyDisabled}
			_, updateErr := executor.docker.ContainerUpdate(
				ctx,
				target.ContainerID,
				client.ContainerUpdateOptions{RestartPolicy: &policy},
			)
			observed, err = executor.Inspect(ctx, target)
			if err != nil || observed.Fenced() {
				return observed, err
			}
			if !observed.RestartDisabled {
				return observed, unknownEffect("database restart policy remains enabled", updateErr)
			}
		}
	}
	if err := record(ctx, RequestShutdown, target); err != nil {
		return Observation{}, err
	}
	observed, err = executor.Inspect(ctx, target)
	if err != nil || observed.Fenced() {
		return observed, err
	}
	if observed.Status != Running || !observed.RestartDisabled {
		return observed, errs.New(errs.KindStateConflict, "database predecessor changed before graceful shutdown")
	}
	// Docker's negative stop timeout disables forceful termination. Our HTTP
	// request remains bounded by the assigned context. An expired request says
	// nothing about the daemon-side effect; the caller must reconcile it.
	noForce := -1
	_, stopErr := executor.docker.ContainerStop(ctx, target.ContainerID, client.ContainerStopOptions{
		Signal: shutdownSignal(target.Engine), Timeout: &noForce,
	})
	observed, err = executor.Inspect(ctx, target)
	if err != nil || observed.Fenced() {
		return observed, err
	}
	return observed, unknownEffect("database predecessor shutdown has not been observed", stopErr)
}

func unknownEffect(message string, cause error) error {
	if cause != nil {
		return errs.Wrap(errs.KindRequestFailed, cause)
	}
	return errs.New(errs.KindStateConflict, message)
}

func shutdownSignal(engine Engine) string {
	if engine == Postgres {
		return "SIGINT"
	}
	return "SIGTERM"
}
