package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/metadata"
)

func supportsIngressFailureDiagnostics(stream agentStream) bool {
	headers, ok := stream.(interface{ Header() (metadata.MD, error) })
	if !ok {
		return false
	}
	values, err := headers.Header()
	version := values.Get(ingressexecution.FailureDiagnosticHeader)
	return err == nil && len(version) == 1 && version[0] == ingressexecution.FailureDiagnosticVersion
}

func (exchange *nativeExchange) offerIngressFailureDiagnostic(
	ctx context.Context, result *agentpb.PublicIngressResultRequest, stage ingressexecution.FailureStage,
) {
	if !exchange.ingressFailureDiagnostics || stage == "" || ctx.Err() != nil || exchange.ctx.Err() != nil {
		return
	}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_PublicIngressFailureDiagnostic{
		PublicIngressFailureDiagnostic: ingressexecution.EncodeFailureDiagnostic(result, stage),
	}}
	// Only this stream's writer sees the notification. A reconnect creates
	// another exchange and never replays diagnostic messages from this queue.
	select {
	case exchange.outgoing <- message:
	case <-exchange.done:
	default:
	}
}
