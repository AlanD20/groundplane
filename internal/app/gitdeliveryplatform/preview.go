package gitdeliveryplatform

import (
	"context"
	"github.com/AlanD20/groundplane/internal/app/publicingressplatform"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewcleanup"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewprovision"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewpublication"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewretry"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PreviewMutationAdmission interface {
	CheckMutation(context.Context, string) error
}

type PreviewOwners struct {
	Hierarchy    *etcd.HierarchyRepository
	Deletions    *hierarchydeletion.Service
	Environments handlers.EnvironmentMutator
	Services     handlers.ServiceMutator
	Routes       interface {
		gitpreviewprovision.ZoneOwner
		gitpreviewpublication.RouteCreator
	}
}

func (runtime *Runtime) configurePreview(owners PreviewOwners, ingress publicingressplatform.Controller) error {
	if runtime.previewHTTP == nil || !ingress.HasPreviewEdge() {
		return nil
	}
	if runtime.previewWorker != nil {
		return errs.New(errs.KindStateConflict, "Preview worker is already configured")
	}
	environments, environmentsReady := owners.Environments.(gitpreviewprovision.EnvironmentOwner)
	services, servicesReady := owners.Services.(gitpreviewprovision.ServiceOwner)
	if !environmentsReady || !servicesReady {
		return errs.New(errs.KindInternal, "Preview Environment and Service owners are required")
	}
	http := runtime.previewHTTP
	store, queue := http.store, http.queue
	leases := networkreservations.NewPlanner(store)
	presets, err := gitpreviewpreset.NewRepository(store)
	if err != nil {
		return err
	}
	target, err := ingress.PreviewTarget(store, http.policies, presets, leases, runtime.bridge)
	if err != nil {
		return err
	}
	nativeCleanup, err := gitpreviewcleanup.NewEnvironment(store, owners.Deletions, queue)
	if err != nil {
		return err
	}
	teardown, err := gitpreviewcleanup.NewPreviewEnvironment(nativeCleanup, leases)
	if err != nil {
		return err
	}
	hierarchy := owners.Hierarchy
	provisioner, err := gitpreviewprovision.New(
		environments, owners.Routes, services, teardown, hierarchy, presets, hierarchy, store, queue,
	)
	if err != nil {
		return err
	}
	hostnames, err := ingress.PreviewHostnames(store, queue, owners.Routes, presets)
	if err != nil {
		return err
	}
	cleanup, err := gitpreviewretry.New(
		store,
		queue,
		http.Service,
		hostnames.Edge,
		teardown,
		http.receipts,
		http.replay,
	)
	if err != nil {
		return err
	}
	worker, err := runtime.Operator.ConfigurePreviewWorker(
		provisioner,
		runtime.bridge,
		target.CaptureTarget,
		hostnames,
		queue,
		http.admission,
	)
	if err != nil {
		return err
	}
	http.previewCleanupOperator = cleanup
	http.Service.ConfigureCleanupRetry(cleanup.Availability)
	runtime.previewWorker = worker
	return nil
}
