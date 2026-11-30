package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareBlueprintRouteSettlement acknowledges the Route in the immutable authored input
// before the router needs it. It does not claim that the host is serving it.
func (repository *EnvironmentBlueprintRepository) PrepareBlueprintRouteSettlement(
	ctx context.Context, work workqueue.View, unit blueprintunits.Unit,
	route projectionrecord.EnvironmentRouteProjection, at time.Time,
) (workqueue.Change, error) {
	parent := work.Task.Task
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return workqueue.Change{}, err
	}
	if repository == nil || repository.HierarchyRepository == nil ||
		parent.Validate() != nil || parent.Action != workexecution.ActionApply || work.ReadRevision <= 0 ||
		unit.Target.Kind != ids.KindRoute || unit.Removal {
		return workqueue.Change{}, errs.New(errs.KindValidationFailed, "Blueprint Route settlement identity is invalid")
	}
	ledger, err := blueprintunits.NewRepository(repository.store)
	if err != nil {
		return workqueue.Change{}, err
	}
	snapshot, err := ledger.LoadAtRevision(ctx, parent.Scope.EnvironmentID, work.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if snapshot.HeadTaskID != parent.ID {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Route parent is no longer current")
	}
	parentKey := workqueue.TaskKey(parent.ID)
	workKey := workqueue.ItemKey(work.Item.Item.ID)
	rootKey := blueprints.EnvironmentBlueprintRootKey(parent.Scope.EnvironmentID, parent.ID)
	identitiesKey := blueprints.EnvironmentBlueprintOwnedIdentitiesKey(parent.Scope.EnvironmentID, parent.ID)
	routeGenerationsKey := blueprints.RouteGenerationsKey(parent.Scope.EnvironmentID, parent.ID)
	keys := []string{parentKey, workKey, rootKey, identitiesKey, routeGenerationsKey}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: snapshot.ReadRevision})
	if err != nil {
		return workqueue.Change{}, err
	}
	if read == nil || read.ReadRevision != snapshot.ReadRevision || len(read.Values) != len(keys) {
		return workqueue.Change{}, errs.New(errs.KindInternal, "Blueprint Route settlement evidence is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	guards := make([]keyvalue.Condition, 0, len(keys))
	for index, key := range keys {
		value := read.Values[index]
		if value == nil && key == routeGenerationsKey {
			guards = append(guards, keyvalue.Condition{Key: key})
			continue
		}
		if value == nil || value.Key != key {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"Blueprint Route settlement authority is unavailable",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: value.ModRevision})
	}
	if read.Values[0].ModRevision != work.Task.Revision || read.Values[1].ModRevision != work.Item.Revision {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Route work changed")
	}
	desired, found, err := blueprints.ReadDesiredInputRevision(
		ctx,
		repository.store,
		parent.Scope.EnvironmentID,
		parent.ID,
		snapshot.ReadRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	owned, ownedFound, err := blueprints.ReadOwnedIdentitiesRevision(
		ctx, repository.store, parent.Scope.EnvironmentID, parent.ID, snapshot.ReadRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !found || !ownedFound ||
		desired.Revision != read.Values[2].ModRevision || desired.ReadRevision != snapshot.ReadRevision ||
		owned.Revision != read.Values[3].ModRevision || owned.ReadRevision != snapshot.ReadRevision ||
		desired.Record.EnvironmentID != parent.Scope.EnvironmentID ||
		desired.Record.RevisionID != parent.ID ||
		!authoredRouteSelectionMatches(desired.Record, owned.Record, unit, route) {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Route authored selection changed")
	}
	encoded, err := projectionrecord.EncodeEnvironmentDesiredInputStorage(desired.Record)
	if err != nil {
		return workqueue.Change{}, err
	}
	digest := sha256.Sum256(encoded)
	clear(encoded)
	if hex.EncodeToString(digest[:]) != parent.Intent.SHA256 {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Blueprint Route desired input differs from captured intent",
		)
	}
	change, err := blueprintunits.PrepareDefinitionWorkSettlement(snapshot, work, unit, read.Values[2].ModRevision, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, guards...)
	return change, nil
}

func authoredRouteSelectionMatches(desired projectionrecord.EnvironmentDesiredInput,
	owned projectionrecord.EnvironmentOwnedIdentities, unit blueprintunits.Unit,
	route projectionrecord.EnvironmentRouteProjection) bool {
	if route.Desired.ID != unit.Target.ID {
		return false
	}
	routes, err := projectionrecord.AuthoredRouteProjections(desired, owned)
	if err != nil {
		return false
	}
	for _, authored := range routes {
		if authored.Desired.ID == unit.Target.ID {
			return authored.EnvironmentID == route.EnvironmentID && authored.Desired == route.Desired &&
				authored.DesiredGeneration == route.DesiredGeneration
		}
	}
	return false
}
