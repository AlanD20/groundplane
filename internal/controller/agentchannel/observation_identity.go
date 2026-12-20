package agentchannel

import (
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// recordWorkExecutor binds the native Work identity returned by registration,
// independently of the connection's credential enrollment generation.
func (s *Session) recordWorkExecutor(identity workexecution.Identity, process [16]byte) error {
	if identity.Validate() != nil || identity.Executor != workexecution.Agent || identity.AgentID != s.agentID {
		return errs.New(errs.KindInternal, "Agent registration returned an invalid executor identity")
	}
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	state := s.state
	if !s.processAuthenticationCurrentLocked() || process == [16]byte{} ||
		state.processAuthentication.ProcessGeneration != process || state.workExecutor != (workexecution.Identity{}) ||
		state.remotePeer != nil && state.remotePeer.initial.Identity.HostID != identity.HostID {
		return errs.New(errs.KindStateConflict, "Agent executor registration no longer identifies this process")
	}
	state.workExecutor = identity
	return nil
}

// The Registry lock covers both process registration and session replacement.
func (state *sessionState) matchesObservation(
	agentID string, executorGeneration uint64, process [16]byte, ingress *agentpb.ObservePublicIngress,
) bool {
	if process != [16]byte{} && state.processAuthentication.ProcessGeneration != process {
		return false
	}
	if ingress != nil {
		return state.readyReported && state.generation == ingress.EnrollmentGeneration &&
			state.remotePeer.matchesIngressPeer(ingress)
	}
	if executorGeneration == 0 {
		return true // Unpinned auxiliary reads retain their existing contract.
	}
	return process != [16]byte{} && state.workExecutor.Executor == workexecution.Agent &&
		state.workExecutor.AgentID == agentID && state.workExecutor.Generation == executorGeneration
}

func (r *Registry) observationSessionCurrentLocked(agentID string, state *sessionState) bool {
	return state != nil && r.agents[agentID] == state && state.online && !state.revoked && !closed(state.done)
}

func (r *Registry) observationCurrentLocked(agentID string, state *sessionState, command *observationCommand) bool {
	return command != nil && r.observationSessionCurrentLocked(agentID, state) &&
		state.activeObservation == command && command.ctx.Err() == nil &&
		(command.hostID == "" || command.hostID == state.workExecutor.HostID) &&
		state.matchesObservation(
			agentID,
			command.executorGeneration,
			command.process,
			command.request.GetPublicIngress(),
		)
}
