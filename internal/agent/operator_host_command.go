package agent

import (
	"context"
	"sync"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/internal/infra/docker/operatorhostexec"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type OperatorHostExecutor interface {
	Run(context.Context, operatorhostpolicy.Command) (operatorhostexec.Result, error)
}

func (c *Client) SetOperatorHostExecutor(executor OperatorHostExecutor) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || !c.remoteEnrollment.Valid() || executor == nil || c.operatorCommands != nil {
		return errs.New(errs.KindStateConflict, "restricted command executor requires an enrolled Agent before startup")
	}
	c.operatorCommands = executor
	return nil
}

type operatorHostCommandSession struct {
	ctx       context.Context
	cancel    context.CancelFunc
	executor  OperatorHostExecutor
	mu        sync.Mutex
	lastID    string
	activeID  string
	cancelRun context.CancelFunc
	workers   sync.WaitGroup
}

func (c *Client) openOperatorHostCommands(parent context.Context, stream agentStream) *operatorHostCommandSession {
	headers, ok := stream.(interface{ Header() (metadata.MD, error) })
	if c.operatorCommands == nil || !c.remoteEnrollment.Valid() || !ok {
		return nil
	}
	values, err := headers.Header()
	capability := values.Get(agentprotocol.OperatorHostCommandHeader)
	if err != nil || len(capability) != 1 || capability[0] != agentprotocol.OperatorHostCommandVersion {
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	return &operatorHostCommandSession{ctx: ctx, cancel: cancel, executor: c.operatorCommands}
}

func (s *operatorHostCommandSession) close() {
	if s != nil {
		s.cancel()
		s.workers.Wait()
	}
}

func (c *Client) handleOperatorHostCommand(
	s *operatorHostCommandSession, native *nativeExchange, message *agentpb.ControllerMessage,
) error {
	request := message.GetOperatorHostCommandRequest()
	enrollment := c.remoteEnrollment
	if s == nil || request == nil || proto.Size(message) > agentprotocol.OperatorHostCommandRequestBytes ||
		len(message.ProtoReflect().GetUnknown()) != 0 || len(request.ProtoReflect().GetUnknown()) != 0 ||
		!agentprotocol.ValidOperatorHostCommandID(request.RequestId) || !enrollment.Valid() ||
		request.HostId != enrollment.HostID || request.AgentId != enrollment.AgentID ||
		request.EnrollmentGeneration != enrollment.Generation {
		return invalidOperatorHostCommand()
	}
	command := operatorhostpolicy.Command{
		Executable: request.Executable, Args: request.Arguments, Script: request.Script,
	}
	if err := command.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	if request.RequestId <= s.lastID || s.activeID != "" || s.ctx.Err() != nil {
		s.mu.Unlock()
		return invalidOperatorHostCommand()
	}
	ctx, cancel := context.WithTimeout(s.ctx, agentprotocol.OperatorHostCommandTimeout)
	s.lastID, s.activeID, s.cancelRun = request.RequestId, request.RequestId, cancel
	s.workers.Add(1)
	s.mu.Unlock()
	go s.run(ctx, cancel, native, request.RequestId, command)
	return nil
}

func (s *operatorHostCommandSession) run(
	ctx context.Context,
	cancel context.CancelFunc,
	native *nativeExchange,
	id string,
	command operatorhostpolicy.Command,
) {
	defer s.workers.Done()
	defer cancel()
	result, err := s.executor.Run(ctx, command)
	reply := &agentpb.OperatorHostCommandResult{RequestId: id}
	if err == nil && ctx.Err() == nil && result.ExitCode >= 0 && result.ExitCode <= 255 &&
		len(result.Stdout) <= operatorhostexec.MaximumOutputBytes &&
		len(result.Stderr) <= operatorhostexec.MaximumOutputBytes {
		reply.Available, reply.ExitCode, reply.Truncated = true, result.ExitCode, result.Truncated
		reply.Stdout, reply.Stderr = []byte(result.Stdout), []byte(result.Stderr)
	}
	s.mu.Lock()
	s.activeID, s.cancelRun = "", nil
	s.mu.Unlock()
	select {
	case native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_OperatorHostCommandResult{
		OperatorHostCommandResult: reply,
	}}:
	case <-s.ctx.Done():
	}
}

func (s *operatorHostCommandSession) cancelRequest(message *agentpb.ControllerMessage) error {
	cancel := message.GetOperatorHostCommandCancel()
	if s == nil || cancel == nil || len(message.ProtoReflect().GetUnknown()) != 0 ||
		len(cancel.ProtoReflect().GetUnknown()) != 0 || !agentprotocol.ValidOperatorHostCommandID(cancel.RequestId) {
		return invalidOperatorHostCommand()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeID == cancel.RequestId {
		s.cancelRun()
	}
	return nil
}

func invalidOperatorHostCommand() error {
	return errs.New(errs.KindValidationFailed, "restricted host command does not identify this enrolled Agent session")
}
