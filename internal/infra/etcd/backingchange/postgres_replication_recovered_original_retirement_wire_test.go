package backingchange

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func interruptedRetirementTestWire(t *testing.T, endpoint InterruptedPostgresReplicationServingEndpoint,
	scope InterruptedPostgresReplicationOriginalRetirement,
) *agentpb.BackingChangePostgresReplicationBridgeRetirementScope {
	t.Helper()
	wire := interruptedServingStartTestWire(endpoint.Endpoint.Start)
	start := wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start
	start.OriginalRetirement = &executionplan.PostgresReplicationInterruptedOriginalRetirementScope{
		Switch: endpoint.Switch, SwitchRevision: endpoint.SwitchRevision, ServingFloor: endpoint.Floor,
		Serving: scope.ServingReceipt, ServingRevision: scope.Basis.ServingRevision, Basis: scope.Basis, Grant: scope.Grant,
	}
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		expected, progressErr := executionplan.InterruptedPostgresReplicationVerifyServingEffect(wire, endpoint.Switch)
		t.Fatalf(
			"encode exact PostgreSQL retirement delivery: %v (serving effect matched: %t, fence matched: %t, serving observation after endpoint: %t, basis validation: %v, progress: %v)",
			err,
			expected == scope.ServingReceipt.Effect,
			scope.Basis.Fence == wire.WriterFenceRecovery.Isolation,
			!scope.Basis.Serving.ObservedAt.Before(endpoint.Floor.ObservedAt),
			scope.Basis.Validate(),
			progressErr,
		)
	}
	return delivery.GetScope()
}
