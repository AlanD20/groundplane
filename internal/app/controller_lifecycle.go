package app

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/app/controllerlifecycle"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Run supervises HTTP, the local Agent channel, and the scheduler as one
// Controller lifetime. It joins every runtime before closing the etcd Store
// that NewController created.
func (c *Controller) Run(ctx context.Context) error {
	if ctx == nil {
		return errs.New(errs.KindInternal, "controller run context is required")
	}
	if c.workExecution == nil {
		return errs.New(errs.KindInternal, "controller execution runtime is not configured")
	}
	var serveAgentBootstrap func(context.Context) error
	if c.agentBootstrap != nil {
		if err := c.agentBootstrap.Bind(ctx); err != nil {
			return c.closeAfterRun(wrapControllerRunError("bind remote Agent bootstrap", err))
		}
		serveAgentBootstrap = c.agentBootstrap.Run
	}
	background := []controllerlifecycle.Worker{
		c.scheduler,
		c.localAgent,
		c.runners,
		c.resolverConfiguration,
		c.taskAlerts,
		c.monitoring,
	}
	runtimes := []controllerlifecycle.Runtime{
		{Operation: "run execution runtime", Stopped: "execution runtime", Run: c.workExecution.Run},
		{Operation: "run Git delivery", Stopped: "Git delivery runtime", Run: c.gitDelivery},
		{Operation: "serve HTTP", Stopped: "http server", Run: c.serveHTTP},
		{Operation: "serve Agent channel", Stopped: "agent channel", Run: c.agent.Run},
		{Operation: "serve remote Agent bootstrap", Stopped: "remote Agent bootstrap", Run: serveAgentBootstrap},
		{Operation: "reconcile etcd container", Stopped: "etcd container reconciliation", Run: c.etcdContainer.Run},
	}
	return c.closeAfterRun(controllerlifecycle.Run(ctx, background, runtimes)...)
}

func (c *Controller) serveHTTP(ctx context.Context) error {
	return c.server.Serve(ctx, c.Config.HTTPAddresses())
}

func (c *Controller) closeAfterRun(failures ...error) error {
	if c.localState != nil {
		failures = append(failures, wrapControllerRunError("close local Controller state", c.localState.Close()))
	}
	joined := errors.Join(append(failures,
		wrapControllerRunError("close platform runtime", c.container.Close()),
		wrapControllerRunError("close etcd", c.store.Close()),
		wrapControllerRunError("close etcd container lifecycle", c.etcdContainer.Close()),
	)...)
	if joined != nil {
		return errs.Wrap(errs.KindInternal, joined)
	}
	return nil
}

func wrapControllerRunError(operation string, err error) error {
	return controllerlifecycle.Wrap(operation, err)
}
