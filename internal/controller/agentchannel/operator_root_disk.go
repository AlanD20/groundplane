package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorrootdisk"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type operatorDiskCommand struct {
	ctx     context.Context
	request *agentpb.OperatorRootDiskRequest
	result  chan operatorrootdisk.Usage
}

func unavailableOperatorDisk() error {
	return errs.New(errs.KindRequestUnavailable, "root filesystem capacity is unavailable on the selected Agent")
}

// OperatorChatRootDisk reads capacity on the exact authenticated remote host
// enrollment. An unavailable or replaced session never falls back to another.
func (r *Registry) OperatorChatRootDisk(
	ctx context.Context, hostID string, generation uint64,
) (string, error) {
	if ids.Validate(ids.KindHost, hostID) != nil || generation == 0 {
		return "", errs.New(
			errs.KindValidationFailed,
			"root filesystem diagnostic requires an exact remote Host enrollment",
		)
	}
	ctx, cancel := context.WithTimeout(ctx, operatorrootdisk.Timeout)
	defer cancel()
	r.mu.Lock()
	var agentID string
	var state *sessionState
	for candidateID, candidate := range r.agents {
		if !r.operatorDiskReadyLocked(candidateID, candidate, hostID, generation) {
			continue
		}
		if state != nil {
			r.mu.Unlock()
			return "", unavailableOperatorDisk()
		}
		agentID, state = candidateID, candidate
	}
	if state == nil || state.activeOperatorDisk != nil {
		r.mu.Unlock()
		return "", unavailableOperatorDisk()
	}
	command := &operatorDiskCommand{
		ctx: ctx, request: &agentpb.OperatorRootDiskRequest{
			RequestId: ids.NewULID(), HostId: hostID, AgentId: agentID, EnrollmentGeneration: generation,
		},
		result: make(chan operatorrootdisk.Usage, 1),
	}
	state.activeOperatorDisk = command
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if state.activeOperatorDisk == command {
			state.activeOperatorDisk = nil
		}
	}()
	select {
	case state.operatorDiskCommands <- command:
	case <-state.done:
		return "", unavailableOperatorDisk()
	case <-ctx.Done():
		return "", unavailableOperatorDisk()
	}
	select {
	case usage := <-command.result:
		if !usage.Valid() || ctx.Err() != nil {
			return "", unavailableOperatorDisk()
		}
		if _, err := state.remotePeer.current(ctx); err != nil {
			return "", unavailableOperatorDisk()
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.agents[agentID] != state || !r.operatorDiskReadyLocked(agentID, state, hostID, generation) {
			return "", unavailableOperatorDisk()
		}
		return usage.Output(), nil
	case <-state.done:
		return "", unavailableOperatorDisk()
	case <-ctx.Done():
		return "", unavailableOperatorDisk()
	}
}

func (r *Registry) operatorDiskReadyLocked(agentID string, state *sessionState, hostID string, generation uint64) bool {
	if state == nil || state.remotePeer == nil || !state.operatorDiskReady || !state.readyReported ||
		!state.online || state.revoked || closed(state.done) || !r.auxiliaryAllowedLocked(agentID, state) {
		return false
	}
	enrollment := state.remotePeer.initial
	return enrollment.HostRevision > 0 && enrollment.Identity.Valid() && enrollment.Identity.HostID == hostID &&
		enrollment.Identity.AgentID == agentID && enrollment.Identity.Generation == generation &&
		state.generation == generation && state.workExecutor.AgentID == agentID && state.workExecutor.HostID == hostID
}

func (s *Session) operatorDiskCommandCurrent(command *operatorDiskCommand) bool {
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	return command.ctx.Err() == nil && s.registry.agents[s.agentID] == s.state &&
		s.state.activeOperatorDisk == command &&
		s.registry.operatorDiskReadyLocked(
			s.agentID,
			s.state,
			command.request.HostId,
			command.request.EnrollmentGeneration,
		)
}

func (s *Session) sendOperatorDiskCommand(
	stream agentpb.AgentChannel_ConnectServer, command *operatorDiskCommand,
) error {
	if !s.operatorDiskCommandCurrent(command) {
		return nil
	}
	return stream.Send(&agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_OperatorRootDiskRequest{OperatorRootDiskRequest: command.request},
	})
}

func (s *Session) recordOperatorDiskReady(available bool) {
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	if s.processAuthenticationCurrentLocked() {
		s.state.operatorDiskReady = available && s.remote != nil
	}
}

func (s *Session) acceptOperatorRootDiskResult(message *agentpb.AgentMessage) error {
	result := message.GetOperatorRootDiskResult()
	usage := operatorrootdisk.Usage{
		Size: result.GetSizeBytes(),
		Used: result.GetUsedBytes(),
		Free: result.GetFreeBytes(),
	}
	if !operatorrootdisk.ValidRequestID(result.GetRequestId()) ||
		proto.Size(message) > operatorrootdisk.MaximumEnvelopeBytes ||
		len(message.ProtoReflect().GetUnknown()) != 0 || len(result.ProtoReflect().GetUnknown()) != 0 ||
		(result.Available && !usage.Valid()) || (!result.Available && usage != (operatorrootdisk.Usage{})) {
		return errs.New(errs.KindValidationFailed, "Agent root filesystem result is invalid")
	}
	r := s.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	command := s.state.activeOperatorDisk
	if command == nil || command.request.RequestId != result.RequestId || r.agents[s.agentID] != s.state ||
		!r.operatorDiskReadyLocked(s.agentID, s.state, command.request.HostId, command.request.EnrollmentGeneration) {
		return nil
	}
	select {
	case command.result <- usage:
	default:
	}
	return nil
}
