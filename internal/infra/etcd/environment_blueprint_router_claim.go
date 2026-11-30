package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

// RequireBlueprintRouterUnclaimed captures the reverse Host-publication
// fence at the same revision as the authored or executable Blueprint input.
func (repository *EnvironmentBlueprintRepository) RequireBlueprintRouterUnclaimed(
	ctx context.Context, environmentID string, revision int64,
) (keyvalue.Condition, error) {
	return publicingress.RequireEnvironmentRouterUnclaimed(ctx, repository.store, environmentID, revision)
}
