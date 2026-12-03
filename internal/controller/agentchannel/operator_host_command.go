package agentchannel

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/internal/infra/docker/operatorhostexec"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type operatorHostCommand struct {
	ctx     context.Context
	request *agentpb.OperatorHostCommandRequest
	sent    chan bool
	reply   chan *agentpb.OperatorHostCommandResult
}

type operatorHostCommandEvent struct {
	command *operatorHostCommand
	cancel  bool
}

func unavailableOperatorHostCommand() error {
	return errs.New(errs.KindRequestUnavailable, "restricted command is unavailable on the selected Agent")
}

// OperatorChatCommand uses only the exact current authenticated remote
// enrollment. An interrupted command is never dispatched again.
func (r *Registry) OperatorChatCommand(
	ctx context.Context, hostID string, generation uint64, command operatorhostpolicy.Command,
) (operatorhostexec.Result, error) {
	if ids.Validate(ids.KindHost, hostID) != nil || generation == 0 {
		return operatorhostexec.Result{}, errs.New(
			errs.KindValidationFailed,
			"restricted command requires an exact Host",
		)
	}
	if err := command.Validate(); err != nil {
		return operatorhostexec.Result{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, agentprotocol.OperatorHostCommandTimeout)
	defer cancel()
	r.mu.Lock()
	var agentID string
	var state *sessionState
	for candidateID, candidate := range r.agents {
		if !r.operatorCommandReadyLocked(candidateID, candidate, hostID, generation) {
			continue
		}
		if state != nil {
			r.mu.Unlock()
			return operatorhostexec.Result{}, unavailableOperatorHostCommand()
		}
		agentID, state = candidateID, candidate
	}
	if state == nil || state.activeOperatorCommand != nil || ctx.Err() != nil {
		r.mu.Unlock()
		return operatorhostexec.Result{}, unavailableOperatorHostCommand()
	}
	pending := &operatorHostCommand{
		ctx: ctx,
		request: &agentpb.OperatorHostCommandRequest{
			RequestId: ids.NewULID(), HostId: hostID, AgentId: agentID, EnrollmentGeneration: generation,
			Executable: command.Executable, Arguments: slices.Clone(command.Args), Script: command.Script,
		},
		sent: make(chan bool, 1), reply: make(chan *agentpb.OperatorHostCommandResult, 1),
	}
	state.activeOperatorCommand = pending
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if state.activeOperatorCommand == pending {
			state.activeOperatorCommand = nil
		}
	}()
	select {
	case state.operatorCommandEvents <- operatorHostCommandEvent{command: pending}:
	case <-state.done:
		return operatorhostexec.Result{}, unavailableOperatorHostCommand()
	case <-ctx.Done():
		return operatorhostexec.Result{}, ctx.Err()
	}
	select {
	case result := <-pending.reply:
		if !result.Available || ctx.Err() != nil {
			return operatorhostexec.Result{}, unavailableOperatorHostCommand()
		}
		if _, err := state.remotePeer.current(ctx); err != nil {
			return operatorhostexec.Result{}, unavailableOperatorHostCommand()
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.agents[agentID] != state || !r.operatorCommandReadyLocked(agentID, state, hostID, generation) {
			return operatorhostexec.Result{}, unavailableOperatorHostCommand()
		}
		return operatorhostexec.Result{
			Stdout: string(
				result.Stdout,
			), Stderr: string(result.Stderr), ExitCode: result.ExitCode, Truncated: result.Truncated,
		}, nil
	case <-state.done:
		return operatorhostexec.Result{}, unavailableOperatorHostCommand()
	case <-ctx.Done():
		cancelOperatorHostCommand(ctx, state, pending)
		return operatorhostexec.Result{}, ctx.Err()
	}
}

func cancelOperatorHostCommand(ctx context.Context, state *sessionState, pending *operatorHostCommand) {
	// Keep the session reservation until the Agent's return after cleanup.
	// Breaking the stream cancels the Agent worker if control delivery fails.
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 12*time.Second)
	defer stop()
	select {
	case sent := <-pending.sent:
		if !sent {
			return
		}
	case <-state.done:
		return
	case <-cleanup.Done():
		state.cancel()
		return
	}
	select {
	case state.operatorCommandEvents <- operatorHostCommandEvent{command: pending, cancel: true}:
	case <-pending.reply:
		return
	case <-state.done:
		return
	case <-cleanup.Done():
		state.cancel()
		return
	}
	select {
	case <-pending.reply:
	case <-state.done:
	case <-cleanup.Done():
		state.cancel()
	}
}

func (r *Registry) operatorCommandReadyLocked(
	agentID string, state *sessionState, hostID string, generation uint64,
) bool {
	if state == nil || state.remotePeer == nil || !state.operatorCommandReady || !state.readyReported ||
		!state.online || state.revoked || closed(state.done) || !r.auxiliaryAllowedLocked(agentID, state) {
		return false
	}
	enrollment := state.remotePeer.initial
	return enrollment.HostRevision > 0 && enrollment.Identity.Valid() && enrollment.Identity.HostID == hostID &&
		enrollment.Identity.AgentID == agentID && enrollment.Identity.Generation == generation &&
		state.generation == generation && state.workExecutor.AgentID == agentID && state.workExecutor.HostID == hostID
}

func (s *Session) sendOperatorHostCommand(
	stream agentpb.AgentChannel_ConnectServer, event operatorHostCommandEvent,
) error {
	command := event.command
	if event.cancel {
		s.registry.mu.Lock()
		current := s.registry.agents[s.agentID] == s.state && s.state.activeOperatorCommand == command
		s.registry.mu.Unlock()
		if !current {
			return nil
		}
		return stream.Send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_OperatorHostCommandCancel{
			OperatorHostCommandCancel: &agentpb.OperatorHostCommandCancel{RequestId: command.request.RequestId},
		}})
	}
	if !s.canSendOperatorHostCommand(command) {
		command.sent <- false
		command.respond(&agentpb.OperatorHostCommandResult{RequestId: command.request.RequestId})
		return nil
	}
	err := stream.Send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_OperatorHostCommandRequest{
		OperatorHostCommandRequest: command.request,
	}})
	command.sent <- err == nil
	return err
}

func (s *Session) canSendOperatorHostCommand(command *operatorHostCommand) bool {
	if command.ctx.Err() != nil || s.remote == nil {
		return false
	}
	if _, err := s.remote.current(command.ctx); err != nil {
		return false
	}
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	return command.ctx.Err() == nil && s.registry.agents[s.agentID] == s.state &&
		s.state.activeOperatorCommand == command && s.registry.operatorCommandReadyLocked(
		s.agentID, s.state, command.request.HostId, command.request.EnrollmentGeneration,
	)
}

func (s *Session) recordOperatorCommandReady(available bool) {
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	if s.processAuthenticationCurrentLocked() {
		s.state.operatorCommandReady = available && s.remote != nil
	}
}

func (s *Session) acceptOperatorHostCommandResult(message *agentpb.AgentMessage) error {
	result := message.GetOperatorHostCommandResult()
	if !agentprotocol.ValidOperatorHostCommandID(result.GetRequestId()) ||
		proto.Size(message) > agentprotocol.OperatorHostCommandResultBytes ||
		len(message.ProtoReflect().GetUnknown()) != 0 || len(result.ProtoReflect().GetUnknown()) != 0 ||
		len(result.Stdout) > operatorhostexec.MaximumOutputBytes ||
		len(result.Stderr) > operatorhostexec.MaximumOutputBytes ||
		result.ExitCode < 0 || result.ExitCode > 255 ||
		(!result.Available && (len(result.Stdout) != 0 ||
			len(result.Stderr) != 0 || result.ExitCode != 0 || result.Truncated)) {
		return errs.New(errs.KindValidationFailed, "Agent restricted command result is invalid")
	}
	r := s.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	command := s.state.activeOperatorCommand
	if command == nil || command.request.RequestId != result.RequestId || r.agents[s.agentID] != s.state {
		return nil
	}
	if !r.operatorCommandReadyLocked(s.agentID, s.state, command.request.HostId, command.request.EnrollmentGeneration) {
		result = &agentpb.OperatorHostCommandResult{RequestId: result.RequestId}
	}
	command.respond(result)
	return nil
}

func (command *operatorHostCommand) respond(result *agentpb.OperatorHostCommandResult) {
	select {
	case command.reply <- result:
	default:
	}
}
