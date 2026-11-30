package transport

import (
	"context"

	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/infra/agentlistener"
)

// RunMaintenance opens only the fixed local Agent socket. It owns the listener
// until bounded repair returns and joins gRPC on cancellation.
func RunMaintenance(ctx context.Context, auth agentchannel.Authenticator, identities agentchannel.WorkIdentityResolver,
	work agentchannel.MaintenanceWork, onReady func(),
) error {
	registry := agentchannel.NewRegistry()
	channel, err := agentchannel.NewMaintenance(auth, registry, identities, work)
	if err != nil {
		return err
	}
	runtime := &Runtime{Registry: registry, listen: agentlistener.Listen, OnReady: onReady}
	return runtime.runLocal(ctx, func(*agentchannel.Registry) (agentChannelGRPCServer, error) {
		return newChannelGRPCServer(channel), nil
	})
}
