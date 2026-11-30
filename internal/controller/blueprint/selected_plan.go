package blueprint

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// scopeAuthoredPlan keeps every desired unit. Only the selected Service and
// unapplied Entries exclusive to it get executable Work. The omitted Work
// dependencies are already acknowledged in the snapshot protected by the
// normal authored publication's resource epoch comparison.
func scopeAuthoredPlan(full blueprintunits.DesiredPlan, snapshot blueprintunits.Snapshot,
	desired projectionrecord.EnvironmentDesiredInput, identities projectionrecord.EnvironmentOwnedIdentities,
	selection string,
) (blueprintunits.DesiredPlan, blueprintunits.DesiredPlan, string, error) {
	if selection == "" {
		return full, full, "", nil
	}
	var empty blueprintunits.DesiredPlan
	if snapshot.HeadRevision <= 0 {
		return empty, empty, "", errs.New(
			errs.KindResourceInUse,
			"Apply the Environment Blueprint before selecting one Service",
		)
	}
	if len(snapshot.Executions) != 0 {
		return empty, empty, "", errs.New(
			errs.KindResourceInUse,
			"Finish the active Blueprint work before applying one Service",
		)
	}
	serviceID := ""
	for _, identity := range identities.Services {
		if identity.Name == selection {
			serviceID = identity.ID
			break
		}
	}
	if ids.Validate(ids.KindService, serviceID) != nil {
		return empty, empty, "", invalidSelectedBlueprintChange()
	}
	entryTargets := make(map[blueprintunits.ResourceKey]bool)
	for _, entry := range identities.Entries {
		if spec, exists := desired.Input.Entries[entry.Name]; exists && exclusiveBlueprintEntry(spec, selection) {
			entryTargets[blueprintunits.ResourceKey{Kind: ids.KindEnvEntry, ID: entry.ID}] = true
		}
	}
	applied := make(map[blueprintunits.ResourceKey]blueprintunits.AppliedRecord, len(snapshot.Applied))
	for _, versioned := range snapshot.Applied {
		receipt := versioned.Record
		if receipt.State == blueprintunits.Diverged || receipt.State == blueprintunits.Uncertain {
			return empty, empty, "", errs.Newf(
				errs.KindResourceInUse,
				"Reconcile Blueprint resource %s before applying one Service",
				receipt.Target.ID,
			)
		}
		if versioned.Revision > 0 && versioned.Revision <= snapshot.ReadRevision {
			applied[receipt.Target] = receipt
		}
	}
	units := make(map[blueprintunits.ResourceKey]blueprintunits.Unit, len(full.Units))
	work := make(map[blueprintunits.ResourceKey]bool)
	service := blueprintunits.ResourceKey{Kind: ids.KindService, ID: serviceID}
	for _, unit := range full.Units {
		if unit.Removal {
			return empty, empty, "", errs.Newf(
				errs.KindResourceInUse, "This Blueprint also removes resource %s. Review a full Apply", unit.Target.ID,
			)
		}
		units[unit.Target] = unit
		if unit.Target == service {
			work[unit.Target] = true
			continue
		}
		if exactAppliedBlueprintUnit(unit, applied[unit.Target]) {
			continue
		}
		if !entryTargets[unit.Target] {
			return empty, empty, "", selectedBlueprintBaselinePending(unit.Target)
		}
		work[unit.Target] = true
	}
	if !work[service] {
		return empty, empty, "", invalidSelectedBlueprintChange()
	}
	full.Units = slices.Clone(full.Units)
	selected := full
	selected.Units = make([]blueprintunits.Unit, 0, len(work))
	for index, unit := range full.Units {
		if !work[unit.Target] {
			continue
		}
		after := make([]blueprintunits.ResourceKey, 0, len(unit.After))
		for _, dependency := range unit.After {
			if work[dependency] {
				after = append(after, dependency)
				continue
			}
			prior, exists := units[dependency]
			if !exists || !exactAppliedBlueprintUnit(prior, applied[dependency]) {
				return empty, empty, "", selectedBlueprintBaselinePending(dependency)
			}
		}
		unit.After = after
		full.Units[index] = unit
		selected.Units = append(selected.Units, unit)
	}
	return full, selected, serviceID, nil
}

func exactAppliedBlueprintUnit(unit blueprintunits.Unit, receipt blueprintunits.AppliedRecord) bool {
	return receipt.Target == unit.Target && receipt.State == blueprintunits.Applied &&
		receipt.Fingerprint == unit.Fingerprint
}

func selectedBlueprintBaselinePending(target blueprintunits.ResourceKey) error {
	return errs.Newf(errs.KindResourceInUse,
		"Blueprint resource %s must be acknowledged at its current inputs before applying one Service", target.ID)
}
