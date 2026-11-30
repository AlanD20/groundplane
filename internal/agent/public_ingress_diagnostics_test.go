package agent

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/metadata"
)

type ingressHeaderStream struct {
	agentStream
	headers metadata.MD
}

func (stream ingressHeaderStream) Header() (metadata.MD, error) { return stream.headers, nil }

func TestIngressDiagnosticsRequireSupportOnTheCurrentStream(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := &agentpb.PublicIngressResultRequest{}
	matched := newNativeExchange(ctx, nil)
	defer matched.close()
	matched.ingressFailureDiagnostics = supportsIngressFailureDiagnostics(ingressHeaderStream{
		headers: metadata.Pairs(ingressexecution.FailureDiagnosticHeader, ingressexecution.FailureDiagnosticVersion),
	})
	matched.offerIngressFailureDiagnostic(ctx, result, ingressexecution.FailureTLS)
	select {
	case message := <-matched.outgoing:
		if message.GetPublicIngressFailureDiagnostic().GetResult() != result {
			t.Fatal("matched stream did not receive the diagnostic observation")
		}
	default:
		t.Fatal("matched stream did not queue the diagnostic")
	}
	cancel()
	matched.offerIngressFailureDiagnostic(t.Context(), result, ingressexecution.FailureTLS)
	if len(matched.outgoing) != 0 {
		t.Fatal("closed authenticated stream accepted telemetry")
	}
	reconnected := newNativeExchange(t.Context(), nil)
	defer reconnected.close()
	reconnected.ingressFailureDiagnostics = supportsIngressFailureDiagnostics(ingressHeaderStream{})
	reconnected.offerIngressFailureDiagnostic(t.Context(), result, ingressexecution.FailureTLS)
	if len(reconnected.outgoing) != 0 {
		t.Fatal("predecessor without a capability header received a diagnostic")
	}
}
