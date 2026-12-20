package controllerbackup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func newDatabaseReplacementReadiness(
	store hostbindings.Reader,
	placement *hostplacement.Resolver,
	owners *backingrecords.Repository,
	registry *agentchannel.Registry,
) backingservices.DatabaseReplacementApplyReadiness {
	return func(ctx context.Context, review backingservices.PreparedDatabaseReplacementReview) ([]keyvalue.Condition, error) {
		selection, plan := review.Selection, review.Plan
		owner := selection.Backing
		if plan.Operation != backingchange.ReplaceWithDatabase || owner.Adapter != "postgres" ||
			owner.AdapterVersion != "16" ||
			plan.BackingProject != owner.ProjectID ||
			plan.Environment != owner.EnvironmentID ||
			plan.Service != owner.ServiceID ||
			selection.Postgres == nil ||
			plan.PriorRuntime == nil {
			return nil, errs.New(
				errs.KindStateConflict,
				"The database replacement review lost its PostgreSQL authority",
			)
		}
		target := selection.Postgres.Target
		primary := selection.Primary
		if primary.HostID != target.Predecessor.HostID ||
			primary.ContainerID != target.Predecessor.Target.ContainerID ||
			!primary.StartedAt.Equal(target.Predecessor.Target.StartedAt) {
			return nil, errs.New(errs.KindStateConflict, "The reviewed PostgreSQL primary changed")
		}
		var placementGuards []keyvalue.Condition
		switch plan.Mode {
		case backingchange.Direct:
			if !plan.Maintenance || target.Managed.InstallationRevision != 0 || review.ManagedPreparation != nil {
				return nil, errs.New(errs.KindStateConflict, "The Direct database replacement review changed")
			}
			local, err := hostbindings.ReadLocal(ctx, store, owner.ReadRevision)
			if err != nil {
				return nil, err
			}
			if local.Binding.HostID != primary.HostID {
				return nil, errs.New(errs.KindStateConflict, "The reviewed Direct PostgreSQL host changed")
			}
			placementGuards = local.Conditions
		case backingchange.Managed:
			managed := target.Managed
			if plan.Maintenance || review.ManagedPreparation == nil || managed != selection.Inventory.Managed ||
				managed.Topology.HostID != primary.HostID {
				return nil, errs.New(
					errs.KindStateConflict,
					"The Managed PostgreSQL database replacement review changed",
				)
			}
			installed, err := owners.ReadManagedPostgresInstallation(ctx, owner)
			if err != nil {
				return nil, err
			}
			if installed.Revision != managed.InstallationRevision ||
				installed.Reference != managed.InstallationReference ||
				installed.Reference != *plan.PriorRuntime ||
				installed.Installation.Topology != managed.Topology {
				return nil, errs.New(errs.KindStateConflict, "The reviewed Managed PostgreSQL installation changed")
			}
			placementGuards = installed.Conditions
		default:
			return nil, errs.New(errs.KindStateConflict, "The reviewed PostgreSQL connection mode changed")
		}
		executor, err := placement.Resolve(ctx, primary.HostID, owner.ReadRevision, workexecution.BackingChange)
		if err != nil {
			return nil, err
		}
		if !executor.BackingPostgresLogicalInterruption || !executor.BackingPostgresConnected ||
			plan.Mode == backingchange.Managed && !executor.BackingPostgresManaged {
			return nil, errs.New(
				errs.KindAgentReadinessChanged,
				"The reviewed Agent is not ready for PostgreSQL database replacement",
			)
		}
		if err := registry.RequireReadyPostgresCatalogProcess(ctx, executor.Identity, executor.ProcessGeneration); err != nil {
			return nil, err
		}
		return keyvalue.MergeExactGuards(placementGuards, executor.Conditions)
	}
}
