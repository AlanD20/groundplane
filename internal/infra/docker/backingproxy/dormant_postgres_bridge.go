package backingproxy

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/moby/moby/api/types/network"
)

// ObservePostgresDormantCandidateTopology verifies the still-serving old
// route while a single exact candidate has inactive bridge intent. The
// caller supplies the bounded Compose and never-started attestation, which
// the observer repeats inside both network censuses.
func (executor *Executor) ObservePostgresDormantCandidateTopology(ctx context.Context,
	topology backingchange.ManagedPostgresTopology, candidateID string, verify func(context.Context) error,
) ([]byte, error) {
	if !dockerID(candidateID) || candidateID == topology.Primary.ContainerID ||
		candidateID == topology.Proxy.ContainerID ||
		verify == nil {
		return nil, invalidInstalledPostgresTopology()
	}
	return executor.observeInstalledPostgresTopology(ctx, topology, &retainedPostgresBridgeConfig{
		dormantID: candidateID, verifyDormant: verify,
	})
}

func (executor *Executor) attestInactivePostgresBridgeConfig(
	ctx context.Context,
	selected Selection,
	upstream network.Inspect,
	retained retainedPostgresBridgeConfig,
) error {
	if retained.dormantID == "" {
		return executor.attestRetainedPostgresBridgeConfig(ctx, selected, upstream, retained)
	}
	if _, live := upstream.Containers[retained.dormantID]; live {
		return invalidInstalledPostgresTopology()
	}
	return retained.verifyDormant(ctx)
}
