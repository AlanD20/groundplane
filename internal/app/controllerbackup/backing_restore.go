package controllerbackup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/controller/backup"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/imagedelivery"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/registryimages"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type BackingRestore struct {
	Routes              handlers.BackingInstanceRestoreOptions
	Rollback            handlers.BackingPostgresRollbackOperator
	RuntimeChange       handlers.BackingPostgresRuntimeChangeOperator
	ManagedAdoption     handlers.BackingPostgresManagedAdoptionOperator
	DatabaseReplacement handlers.BackingDatabaseReplacementOptions
	// Register these preparations together with the database replacement routes.
	DatabaseReplacementPreparations []taskdependencies.Registration
	Preparations                    []taskdependencies.Registration
}

func NewBackingRestore(store keyvalue.Store, cfg config.ControllerConfig, records *etcd.BackupRuntimeRepository,
	registry *agentchannel.Registry, intents *requestidempotency.Coordinator,
	accepted *acceptedaction.Submitter, replay requestidempotency.EvidenceRepository,
	databaseIdentity backupplanning.BackupDatabaseIdentityResolver,
	proxyImage ManagedPostgresAdoptionProxyImage,
) (BackingRestore, error) {
	var zero BackingRestore
	if records == nil || registry == nil {
		return zero, errs.New(errs.KindInternal, "Backing Service restore dependencies are unavailable")
	}
	volumeRoot := cfg.Storage.VolumeRoot
	placement, err := hostplacement.New(store)
	if err != nil {
		return zero, err
	}
	observe, err := backingservices.NewDirectPostgresRestoreObserver(placement, registry)
	if err != nil {
		return zero, err
	}
	sources, err := runtimeconfiguration.New(store)
	if err != nil {
		return zero, err
	}
	releases := releasequeries.NewReader(store)
	replacementImage, err := backingservices.NewPostgresRestoreCandidateImageResolver(
		placement,
		(registryimages.Local{}).ResolvePublicImage,
		imagedelivery.SelectionResolver{Images: registry, Store: store},
	)
	if err != nil {
		return zero, err
	}
	capture, err := backingservices.NewDirectPostgresRestoreConfigurationCapture(
		releases,
		sources,
		(registryimages.Local{}).ResolvePublicImage,
		replacementImage,
	)
	if err != nil {
		return zero, err
	}
	reviewer, err := backingservices.NewDirectPostgresRestoreRuntimeReviewer(
		store,
		releases,
		volumeRoot,
		observe,
		capture,
	)
	if err != nil {
		return zero, err
	}
	mysqlObserve, err := backingservices.NewDirectMySQLRestoreObserver(placement, registry)
	if err != nil {
		return zero, err
	}
	mysqlReviewer, err := backingservices.NewDirectMySQLRestoreRuntimeReviewer(
		store,
		releases,
		sources,
		volumeRoot,
		mysqlObserve,
		(registryimages.Local{}).ResolvePublicImage,
	)
	if err != nil {
		return zero, err
	}
	mysqlTools, err := backup.NewCompiledMySQLInstanceRestoreToolSelector(store, registry)
	if err != nil {
		return zero, err
	}
	planner := records.Planner
	if err := registry.ConfigurePostgresRecoveryCatalogArtifacts(planner); err != nil {
		return zero, err
	}
	owners, err := backingrecords.NewRepository(store)
	if err != nil {
		return zero, err
	}
	inventory, err := backingservices.NewPostgresReplacementInventory(
		store,
		owners,
		placement,
		registry,
		volumeRoot,
		observe,
	)
	if err != nil {
		return zero, err
	}
	replacement, err := backingservices.NewDatabaseReplacementReviewService(
		planner,
		reviewer,
		databaseIdentity,
		inventory,
	)
	if err != nil {
		return zero, err
	}
	review, err := backingservices.NewInstanceRestoreReviewService(
		planner,
		func(ctx context.Context, request backingservices.InstanceRestoreRuntimeRequest) (
			backingservices.InstanceRestoreRuntimeReview, error,
		) {
			if request.Owner.Adapter == "mysql" {
				return mysqlReviewer(ctx, request)
			}
			return reviewer(ctx, request)
		},
		mysqlTools,
	)
	if err != nil {
		return zero, err
	}
	missingPrimary, err := backingservices.NewManagedPostgresMissingPrimaryReview(placement, registry, volumeRoot)
	if err != nil {
		return zero, err
	}
	managedReview, err := backingservices.NewManagedPostgresRestoreReviewer(store, owners, releases, sources,
		(registryimages.Local{}).ResolvePublicImage, replacementImage, missingPrimary)
	if err != nil {
		return zero, err
	}
	if err := review.ConfigureManagedInstanceRestoreReview(managedReview); err != nil {
		return zero, err
	}
	if err := replacement.ConfigureManagedDatabaseReplacementReview(managedReview); err != nil {
		return zero, err
	}
	replacementReady := newDatabaseReplacementReadiness(store, placement, owners, registry)
	replacementApply, err := backingservices.NewDatabaseReplacementApplyService(
		replacement, records, accepted, replay, intents, replacementReady,
	)
	if err != nil {
		return zero, err
	}
	ready := newBackingRestoreReadiness(store, planner, placement, owners)
	apply, err := backingservices.NewInstanceRestoreApplyService(review, records, accepted, replay, intents, ready)
	if err != nil {
		return zero, err
	}
	ledger, err := changeledger.NewRepository(store)
	if err != nil {
		return zero, err
	}
	if err := review.ConfigureMySQLServingRootReview(ledger.ReviewMySQLServingRoot); err != nil {
		return zero, err
	}
	rollback, err := backingservices.NewPostgresRollbackService(ledger, planner, records, accepted, replay, intents,
		newPostgresRollbackReadiness(store, placement))
	if err != nil {
		return zero, err
	}
	pools, err := cfg.AllocationPools()
	if err != nil {
		return zero, err
	}
	runtimeChange, err := newPostgresRuntimeChange(store, volumeRoot, pools.Environment, records, registry,
		accepted, replay, intents, owners, placement, sources, releases)
	if err != nil {
		return zero, err
	}
	managedAdoption, err := newManagedPostgresAdoption(
		store,
		volumeRoot,
		records,
		registry,
		accepted,
		owners,
		placement,
		releases,
		observe,
		proxyImage,
	)
	if err != nil {
		return zero, err
	}
	preparations := append(apply.AcceptedPreparations(), rollback.AcceptedPreparations()...)
	preparations = append(preparations, runtimeChange.AcceptedPreparations()...)
	return BackingRestore{
		Routes:          handlers.BackingInstanceRestoreOptions{Review: review, Apply: apply, Ready: ready},
		Rollback:        rollback,
		RuntimeChange:   runtimeChange,
		ManagedAdoption: managedAdoption,
		DatabaseReplacement: handlers.BackingDatabaseReplacementOptions{
			Review: replacement, Apply: replacementApply, Ready: replacementReady,
		},
		DatabaseReplacementPreparations: replacementApply.AcceptedPreparations(),
		Preparations:                    append(preparations, managedAdoption.AcceptedPreparations()...),
	}, nil
}

func newPostgresRollbackReadiness(
	store hostbindings.Reader,
	placement *hostplacement.Resolver,
) backingservices.PostgresRollbackReadiness {
	return func(ctx context.Context, source changeledger.PostgresRollbackReviewSource) ([]keyvalue.Condition, error) {
		host, err := hostbindings.ReadLocal(ctx, store, source.ReadRevision)
		if err != nil {
			return nil, err
		}
		if host.Binding.HostID != source.OriginalHostID || host.Binding.HostID != source.ForwardHostID {
			return nil, errs.New(
				errs.KindRequestUnavailable,
				"The Agent retaining the original PostgreSQL storage is unavailable",
			)
		}
		executor, err := placement.Resolve(ctx, host.Binding.HostID, source.ReadRevision, workexecution.BackingChange)
		if err != nil {
			if kind, _ := errs.KindOf(err); kind == errs.KindAgentReadinessChanged {
				return nil, errs.New(
					errs.KindRequestUnavailable,
					"The selected Agent is not ready for Backing Service rollback",
				)
			}
			return nil, err
		}
		if source.Plan.Mode == backingchange.Managed && !executor.BackingPostgresManagedRollback {
			return nil, errs.New(
				errs.KindRequestUnavailable,
				"The selected Agent is not ready for Managed PostgreSQL rollback",
			)
		}
		return keyvalue.MergeExactGuards(host.Conditions, executor.Conditions)
	}
}

func newBackingRestoreReadiness(store hostbindings.Reader, planner *backupplanning.Planner,
	placement *hostplacement.Resolver, owners *backingrecords.Repository,
) backingservices.InstanceRestoreApplyReadiness {
	return func(ctx context.Context, review backingservices.PreparedInstanceRestoreReview) ([]keyvalue.Condition, error) {
		plan := review.Plan
		selected, err := planner.PrepareInstanceRestoreSelection(ctx, backupplanning.InstanceRestoreSelectionInput{
			BackingProjectID: plan.BackingProject, RecoveryPointID: plan.RecoveryPoint,
		})
		if err != nil {
			return nil, err
		}
		consumers, err := changeledger.InstanceConsumerReference(plan.Consumers.ID, selected.Consumers)
		if err != nil {
			return nil, err
		}
		owner := selected.Owner
		postgres := owner.Adapter == "postgres" && owner.AdapterVersion == "16"
		mysql := owner.Adapter == "mysql" && owner.AdapterVersion == "8.4"
		managed := plan.Mode == backingchange.Managed && postgres && !plan.Maintenance
		direct := plan.Mode == backingchange.Direct && (postgres || mysql) && plan.Maintenance
		if (!direct && !managed) || plan.Operation != backingchange.RestoreInstance ||
			owner.EnvironmentID != plan.Environment ||
			owner.ServiceID != plan.Service ||
			consumers != plan.Consumers {
			return nil, errs.New(errs.KindRequestUnavailable, "The reviewed Backing Service restore is unavailable")
		}
		if mysql && len(selected.Consumers) != 0 {
			return nil, errs.New(
				errs.KindRequestUnavailable,
				"Direct MySQL instance restore currently requires a Backing Service with no consumers",
			)
		}
		host, err := hostbindings.ReadLocal(ctx, store, owner.ReadRevision)
		if err != nil {
			return nil, err
		}
		executor, err := placement.Resolve(ctx, host.Binding.HostID, owner.ReadRevision, workexecution.BackingChange)
		if err != nil {
			if kind, _ := errs.KindOf(err); kind == errs.KindAgentReadinessChanged {
				return nil, errs.New(
					errs.KindRequestUnavailable,
					"The selected Agent is not ready for Backing Service restore",
				)
			}
			return nil, err
		}
		if mysql && !executor.BackingMySQLDirect {
			return nil, errs.New(
				errs.KindRequestUnavailable,
				"The selected Agent is not ready for Direct MySQL instance restore",
			)
		}
		if managed {
			if !executor.BackingPostgresManaged {
				return nil, errs.New(
					errs.KindRequestUnavailable,
					"The selected Agent is not ready for Managed PostgreSQL instance restore",
				)
			}
			installed, err := owners.ReadManagedPostgresInstallation(ctx, owner)
			if err != nil {
				return nil, err
			}
			if installed.Installation.Topology.HostID != host.Binding.HostID ||
				!matchesManagedRestoreInstallation(review, installed, owner.Environment.VolumeDir) {
				return nil, errs.New(
					errs.KindStateConflict,
					"The Managed PostgreSQL installation changed after restore review",
				)
			}
			return changeledger.JoinPostgresCredentialReadConditions(
				host.Conditions,
				executor.Conditions,
				installed.Conditions,
			)
		}
		if postgres && len(selected.Consumers) > 0 && !executor.BackingPostgresConnected {
			return nil, errs.New(
				errs.KindRequestUnavailable,
				"The selected Agent is not ready to verify PostgreSQL consumer access during restore",
			)
		}
		return keyvalue.MergeExactGuards(host.Conditions, executor.Conditions)
	}
}

func matchesManagedRestoreInstallation(
	review backingservices.PreparedInstanceRestoreReview,
	installed backingrecords.ManagedPostgresInstallationSnapshot,
	volumeDir string,
) bool {
	if review.Plan.PriorRuntime != nil {
		return *review.Plan.PriorRuntime == installed.Reference
	}
	if review.Plan.PriorAbsence == nil || review.ManagedPreparation == nil {
		return false
	}
	absence, err := executionplan.OpenManagedPostgresPredecessorAbsenceFromVolumeDirectory(
		review.PriorAbsence, review.Plan, review.ManagedPreparation.Authority, volumeDir,
	)
	return err == nil && absence.Installation == installed.Reference
}
