package blueprint

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// The applied plan catches previously saved changes that this Apply would
// execute, including router inputs derived from the candidate topology.
func authoredRouterDrift(baseline authoredApplyBaseline, desired core.BlueprintDesiredInput,
	owned projectionrecord.EnvironmentOwnedIdentities, units []blueprintunits.Unit,
) bool {
	previous := baseline.previousInput.Record.Input
	capability := string(core.ComponentCapabilityHTTPRouter)
	oldRouter, oldConfigured := previous.Components[capability]
	newRouter, newConfigured := desired.Components[capability]
	if oldConfigured != newConfigured || !sameAuthoredRouter(oldRouter, newRouter) ||
		!slices.Equal(previous.Routes, desired.Routes) {
		return true
	}
	routerIDs := make(map[string]bool)
	for _, selection := range [][]projectionrecord.OwnedIdentity{baseline.previousIdentities.Record.Components, owned.Components} {
		for _, identity := range selection {
			if identity.Name == capability {
				routerIDs[identity.ID] = true
			}
		}
	}
	for _, unit := range units {
		routerUnit := unit.Target.Kind == ids.KindComponent && routerIDs[unit.Target.ID]
		if (routerUnit || unit.Target.Kind == ids.KindRoute) && !routerUnitAcknowledged(baseline.ledger, unit) {
			return true
		}
	}
	return false
}

func sameAuthoredRouter(left, right core.ComponentSpec) bool {
	return left.Implementation == right.Implementation && left.Enabled == right.Enabled &&
		left.ImplementationConfig == right.ImplementationConfig &&
		left.Settings.Alias == right.Settings.Alias && slices.Equal(left.Settings.ZoneIDs, right.Settings.ZoneIDs)
}

func routerUnitAcknowledged(snapshot blueprintunits.Snapshot, unit blueprintunits.Unit) bool {
	return !unit.Removal && slices.ContainsFunc(
		snapshot.Applied, func(receipt keyvalue.Versioned[blueprintunits.AppliedRecord]) bool {
			return receipt.Revision > 0 && receipt.Revision <= snapshot.EpochRevision &&
				exactAppliedBlueprintUnit(unit, receipt.Record)
		},
	)
}
