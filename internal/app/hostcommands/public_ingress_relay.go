package hostcommands

import (
	"context"
	"io"

	"github.com/AlanD20/groundplane/internal/infra/publicingress"
)

const PublicIngressRelayArgument = publicingress.RelayArgument
const PublicIngressRelayBindEnv = publicingress.RelayBindEnv
const PublicIngressRelayPeerEnv = publicingress.RelayPeerEnv
const PrivateIngressOriginArgument = publicingress.PrivateOriginArgument
const PrivateIngressEdgeArgument = publicingress.PrivateEdgeArgument
const PrivateIngressEdgeProbeArgument = publicingress.PrivateEdgeProbeArgument
const PrivateIngressEdgeOriginReadinessArgument = publicingress.PrivateEdgeOriginReadinessArgument

func RunPrivateIngressOrigin(ctx context.Context) error {
	return publicingress.RunPrivateOriginProcess(ctx)
}

func RunPrivateIngressEdge(ctx context.Context) error {
	return publicingress.RunPrivateEdgeProcess(ctx)
}

func RunPrivateIngressEdgeProbe(ctx context.Context, input io.Reader, output io.Writer) error {
	return publicingress.RunPrivateEdgeProbe(ctx, input, output)
}

func RunPrivateIngressEdgeOriginReadiness(ctx context.Context, input io.Reader, output io.Writer) error {
	return publicingress.RunPrivateEdgeOriginReadiness(ctx, input, output)
}

func RunPublicIngressRelay(ctx context.Context, bind, peer string) error {
	listen, source, err := publicingress.RelayAddresses(bind, peer)
	if err != nil {
		return err
	}
	return publicingress.RunRelay(ctx, listen, source)
}
