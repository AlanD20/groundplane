package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RequireReadyPostgresCatalogProcess matches a fixed durable executor decision
// to the same authenticated process serving PostgreSQL catalog observations.
func (registry *Registry) RequireReadyPostgresCatalogProcess(
	ctx context.Context,
	executor workexecution.Identity,
	process [16]byte,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	agentID := executor.AgentID
	if executor.Validate() != nil || executor.Executor != workexecution.Agent || process == [16]byte{} {
		return errs.New(
			errs.KindAgentReadinessChanged,
			"The reviewed PostgreSQL Agent has no authenticated executor identity",
		)
	}
	registry.mu.Lock()
	state := registry.agents[agentID]
	current := func() bool {
		return registry.observationSessionCurrentLocked(agentID, state) && state.readyReported &&
			!state.assignmentsStopped &&
			registry.auxiliaryAllowedLocked(agentID, state) &&
			state.workExecutor == executor &&
			state.processAuthentication.ProcessGeneration == process &&
			state.processAuthentication.PostgresCatalogRecipient != ""
	}
	if !current() {
		registry.mu.Unlock()
		return postgresCatalogProcessUnavailable()
	}
	remote := state.remotePeer
	registry.mu.Unlock()
	if remote == nil {
		return nil
	}
	if _, err := remote.current(ctx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return postgresCatalogProcessUnavailable()
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if !current() {
		return postgresCatalogProcessUnavailable()
	}
	return ctx.Err()
}

func postgresCatalogProcessUnavailable() error {
	return errs.New(errs.KindAgentReadinessChanged, "The reviewed PostgreSQL Agent process is unavailable or paused")
}
