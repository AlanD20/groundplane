// Package backingproxy applies an approved upstream transition on an existing
// stable managed database proxy through the Agent's local Docker daemon.
package backingproxy

import (
	"context"
	"encoding/hex"
	"net/netip"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
)

const (
	dockerHost       = "unix:///var/run/docker.sock"
	observationLimit = 15 * time.Second
	switchLimit      = 30 * time.Second
	convergenceLimit = 5 * time.Second
)

type Runtime struct {
	ContainerID      string    `json:"container_id"`
	ImageID          string    `json:"image_id"`
	StartedAt        time.Time `json:"started_at"`
	ServiceID        string    `json:"service_id"`
	ComposeName      string    `json:"compose_name"`
	AppliedPlanID    string    `json:"applied_plan_id"`
	RenderGeneration uint64    `json:"render_generation"`
}

type Network struct {
	ID       string `json:"id"`
	DockerID string `json:"docker_id"`
}

// Selection is the exact previously sealed local runtime and private topology.
// Proxy is stable across a transition. Destination is the exact authorized
// database runtime for the new route, including when a rollback targets it.
type Selection struct {
	ProjectID             string     `json:"project_id"`
	EnvironmentID         string     `json:"environment_id"`
	Proxy                 Runtime    `json:"proxy"`
	Destination           Runtime    `json:"destination"`
	DestinationEndpointID string     `json:"destination_endpoint_id"`
	ConsumerNetwork       Network    `json:"consumer_network"`
	ConsumerEndpointID    string     `json:"consumer_endpoint_id"`
	ConsumerIP            netip.Addr `json:"consumer_ip"`
	UpstreamNetwork       Network    `json:"upstream_network"`
}

// RecordMutation durably admits application of these exact endpoints before
// the daemon-side write. Its caller owns the work claim, database fences, and
// recovery decision. A rollback requires a newly approved transition.
type RecordMutation func(context.Context, Selection, backingendpoint.ManagedTransition) error

type Receipt struct {
	ContainerID  string                             `json:"container_id"`
	StartedAt    time.Time                          `json:"started_at"`
	Observation  backingendpoint.ManagedObservation `json:"observation"`
	ConfigSHA256 string                             `json:"config_sha256"`
}

type dockerReader interface {
	ContainerInspect(context.Context, string, client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerList(context.Context, client.ContainerListOptions) (client.ContainerListResult, error)
	NetworkInspect(context.Context, string, client.NetworkInspectOptions) (client.NetworkInspectResult, error)
	Close() error
}

type Executor struct {
	docker   dockerReader
	commands runner.Runner
}

func New(commands runner.Runner) (*Executor, error) {
	if commands == nil {
		return nil, errs.New(errs.KindValidationFailed, "managed database endpoint requires a local runner")
	}
	docker, err := client.New(client.WithHost(dockerHost))
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return &Executor{docker: docker, commands: commands}, nil
}

func (executor *Executor) Close() error { return executor.docker.Close() }

// Inspect re-observes live and restart generations without mutating routing.
// This only proves the proxy state, not the database's readiness or write fence.
func (executor *Executor) Inspect(
	ctx context.Context,
	selected Selection,
	transition backingendpoint.ManagedTransition,
) (backingendpoint.ManagedObservation, error) {
	if ctx == nil {
		return backingendpoint.ManagedObservation{}, errs.New(
			errs.KindValidationFailed,
			"managed database endpoint requires an execution context",
		)
	}
	sealed, err := prepare(selected, transition)
	if err != nil {
		return backingendpoint.ManagedObservation{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, observationLimit)
	defer cancel()
	return executor.observe(ctx, selected, transition, sealed)
}

// Switch changes the upstream of the exact selected proxy under an external
// backing work claim. It never adopts a different container, fences database
// writes, creates routing, or compensates an ambiguous effect on its own.
func (executor *Executor) Switch(
	ctx context.Context,
	selected Selection,
	transition backingendpoint.ManagedTransition,
	record RecordMutation,
) (Receipt, error) {
	if ctx == nil || record == nil || !dockerID(selected.DestinationEndpointID) {
		return Receipt{}, errs.New(
			errs.KindValidationFailed,
			"managed database endpoint requires an execution context and durable action recorder",
		)
	}
	sealed, err := prepare(selected, transition)
	if err != nil {
		return Receipt{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, switchLimit)
	defer cancel()
	observed, err := executor.observe(ctx, selected, transition, sealed)
	if err != nil {
		return Receipt{}, err
	}
	if observed.Converged(transition.After.Generation) {
		return executor.receipt(ctx, selected, transition, observed, sealed)
	}
	if observed.ActiveGeneration == 0 {
		return Receipt{}, errs.New(
			errs.KindStateConflict,
			"unknown active database proxy configuration requires readback before cutover",
		)
	}
	if err := executor.attestDestination(ctx, selected, transition.After.Upstream); err != nil {
		return Receipt{}, err
	}
	activation, err := sealed.PrepareActivation()
	if err != nil {
		return Receipt{}, err
	}
	if err := record(ctx, selected, transition); err != nil {
		return Receipt{}, err
	}
	// Durable admission may take time. Revalidate both immutable identities and
	// routing immediately before applying the captured transition.
	observed, err = executor.observe(ctx, selected, transition, sealed)
	if err != nil {
		return Receipt{}, err
	}
	if observed.Converged(transition.After.Generation) {
		return executor.receipt(ctx, selected, transition, observed, sealed)
	}
	if observed.ActiveGeneration == 0 {
		return Receipt{}, errs.New(
			errs.KindStateConflict,
			"database proxy configuration changed after transition admission",
		)
	}
	if err := executor.attestDestination(ctx, selected, transition.After.Upstream); err != nil {
		return Receipt{}, err
	}
	args := []string{"container", "exec", "--interactive", "--user", activation.User, selected.Proxy.ContainerID}
	output, activationErr := executor.run(ctx, activation.Input, append(args, activation.Command...))
	clear(output)
	// The daemon can commit a change after the HTTP reply is lost. Evaluate
	// readback of the same captured proxy instead of resending the operation.
	return executor.await(ctx, selected, transition, sealed, activationErr)
}

// ReconcileSwitch can only credit a prior transition observed on the same
// proxy and destination. It never writes either manifest or discovery state.
func (executor *Executor) ReconcileSwitch(
	ctx context.Context,
	selected Selection,
	transition backingendpoint.ManagedTransition,
) (Receipt, error) {
	if ctx == nil || !dockerID(selected.DestinationEndpointID) {
		return Receipt{}, errs.New(
			errs.KindValidationFailed,
			"managed endpoint reconciliation requires an exact destination endpoint",
		)
	}
	sealed, err := prepare(selected, transition)
	if err != nil {
		return Receipt{}, err
	}
	return executor.await(ctx, selected, transition, sealed, nil)
}

func (executor *Executor) await(ctx context.Context, selected Selection, transition backingendpoint.ManagedTransition,
	sealed backingendpoint.SealedManagedTransition, activationErr error,
) (Receipt, error) {
	bounded, cancel := context.WithTimeout(ctx, convergenceLimit)
	defer cancel()
	for {
		observed, err := executor.observe(bounded, selected, transition, sealed)
		if err != nil {
			return Receipt{}, err
		}
		if observed.Converged(transition.After.Generation) {
			return executor.receipt(bounded, selected, transition, observed, sealed)
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-timer.C:
		case <-bounded.Done():
			timer.Stop()
			if ctx.Err() != nil {
				return Receipt{}, ctx.Err()
			}
			if activationErr != nil {
				return Receipt{}, activationErr
			}
			return Receipt{}, errs.New(
				errs.KindStateConflict,
				"database proxy live and restart generations have not converged",
			)
		}
	}
}

func (executor *Executor) receipt(ctx context.Context, selected Selection, transition backingendpoint.ManagedTransition,
	observation backingendpoint.ManagedObservation, sealed backingendpoint.SealedManagedTransition,
) (Receipt, error) {
	if err := executor.attestDestination(ctx, selected, transition.After.Upstream); err != nil {
		return Receipt{}, err
	}
	digest := sealed.AfterDigest()
	return Receipt{
		ContainerID: selected.Proxy.ContainerID, StartedAt: selected.Proxy.StartedAt,
		Observation: observation, ConfigSHA256: hex.EncodeToString(digest[:]),
	}, nil
}

func (executor *Executor) observe(ctx context.Context, selected Selection, transition backingendpoint.ManagedTransition,
	sealed backingendpoint.SealedManagedTransition,
) (backingendpoint.ManagedObservation, error) {
	if err := executor.attestProxy(ctx, selected, transition.ServiceID); err != nil {
		return backingendpoint.ManagedObservation{}, err
	}
	output, err := executor.run(
		ctx,
		nil,
		[]string{"container", "exec", selected.Proxy.ContainerID, "sh", "-ec", serviceproxy.EnvoyObservation},
	)
	if err != nil {
		return backingendpoint.ManagedObservation{}, err
	}
	defer clear(output)
	if err := executor.attestProxy(ctx, selected, transition.ServiceID); err != nil {
		return backingendpoint.ManagedObservation{}, err
	}
	return sealed.Observe(output)
}

func (executor *Executor) run(ctx context.Context, input []byte, args []string) ([]byte, error) {
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: "docker", Args: append([]string{"--host=" + dockerHost}, args...),
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Timeout: observationLimit, CaptureLimitBytes: int64(serviceproxy.MaximumObservationBytes), Stdin: slices.Clone(input),
	})
	clear(result.Stderr)
	if err != nil || result.ExitCode != 0 {
		clear(result.Stdout)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errs.New(errs.KindRequestFailed, "managed database proxy Docker operation could not be confirmed")
	}
	return result.Stdout, nil
}
