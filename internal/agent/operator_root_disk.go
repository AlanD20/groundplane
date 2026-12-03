package agent

import (
	"context"
	"os"
	"sync"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/operatorrootdisk"
	"github.com/AlanD20/groundplane/internal/common/runner"
	dockerrootdisk "github.com/AlanD20/groundplane/internal/infra/docker/operatorrootdisk"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type operatorDiskStream struct{ agentStream }

func (s operatorDiskStream) managedGitReady() bool { return sessionManagedGitReady(s.agentStream) }
func (operatorDiskStream) operatorRootDiskReady()  {}

type operatorDiskSession struct {
	ctx     context.Context
	cancel  context.CancelFunc
	image   string
	active  chan struct{}
	workers sync.WaitGroup
}

func (c *Client) openOperatorDisk(parent context.Context, stream agentStream) *operatorDiskSession {
	image := os.Getenv(agentprotocol.AgentImageEnv)
	headers, ok := stream.(interface{ Header() (metadata.MD, error) })
	if !c.remoteEnrollment.Valid() || !imageref.IsDigestPinned(image) || !ok {
		return nil
	}
	values, err := headers.Header()
	capability := values.Get(operatorrootdisk.Header)
	if err != nil || len(capability) != 1 || capability[0] != operatorrootdisk.Version {
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	return &operatorDiskSession{ctx: ctx, cancel: cancel, image: image, active: make(chan struct{}, 1)}
}

func (s *operatorDiskSession) close() {
	if s != nil {
		s.cancel()
		s.workers.Wait()
	}
}

func (c *Client) handleOperatorRootDisk(
	s *operatorDiskSession,
	native *nativeExchange,
	message *agentpb.ControllerMessage,
) error {
	request := message.GetOperatorRootDiskRequest()
	if s == nil || proto.Size(message) > operatorrootdisk.MaximumEnvelopeBytes ||
		len(message.ProtoReflect().GetUnknown()) != 0 || !operatorrootdisk.Matches(request, c.remoteEnrollment) {
		return errs.New(
			errs.KindValidationFailed,
			"agent: root filesystem diagnostic does not identify this enrollment",
		)
	}
	requestID := request.RequestId
	send := func(result *agentpb.OperatorRootDiskResult) {
		frame := &agentpb.AgentMessage{
			Payload: &agentpb.AgentMessage_OperatorRootDiskResult{OperatorRootDiskResult: result},
		}
		select {
		case native.outgoing <- frame:
		case <-s.ctx.Done():
		}
	}
	select {
	case s.active <- struct{}{}:
		s.workers.Add(1)
		go func() {
			defer s.workers.Done()
			defer func() { <-s.active }()
			ctx, cancel := context.WithTimeout(s.ctx, operatorrootdisk.Timeout)
			defer cancel()
			usage, err := dockerrootdisk.Execute(ctx, runner.New(c.logger), s.image, requestID)
			result := &agentpb.OperatorRootDiskResult{RequestId: requestID}
			if err == nil && ctx.Err() == nil {
				result.Available = true
				result.SizeBytes, result.UsedBytes, result.FreeBytes = usage.Size, usage.Used, usage.Free
			}
			send(result)
		}()
	default:
		frame := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_OperatorRootDiskResult{
			OperatorRootDiskResult: &agentpb.OperatorRootDiskResult{RequestId: requestID},
		}}
		select {
		case native.outgoing <- frame:
		default:
		}
	}
	return nil
}
