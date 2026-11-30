package publicingressplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewcleanup"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewdelivery"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewpublication"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type previewHostnames struct {
	*gitpreviewpublication.Service
	*gitpreviewcleanup.Edge
}

func (controller Controller) HasPreviewEdge() bool {
	return controller.edgeHostID != "" && controller.MoveIngress != nil && controller.Operator != nil
}

func (controller Controller) PreviewTarget(
	store keyvalue.Store,
	policies *gitpreviewpolicy.Repository,
	presets *gitpreviewpreset.Repository,
	leases *networkreservations.Planner,
	placement gitpreviewdelivery.PlacementReader,
) (*gitpreviewdelivery.TargetAuthority, error) {
	return gitpreviewdelivery.NewTargetAuthority(store, policies, presets, leases, placement, controller.edgeHostID)
}

// PreviewHostnames shares the configured public edge and the native ingress
// operator for both forward publication and exact generation retirement.
func (controller Controller) PreviewHostnames(
	store keyvalue.Store,
	queue *workqueue.Repository,
	routes gitpreviewpublication.RouteCreator,
	presets *gitpreviewpreset.Repository,
) (*previewHostnames, error) {
	operator, ok := controller.Operator.(*publicingressoperator.Operator)
	if !ok || operator == nil || controller.MoveIngress == nil || controller.edgeHostID == "" ||
		store == nil || queue == nil || routes == nil || presets == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "PR previews require configured public ingress")
	}
	state := storage.NewRepository(store)
	publication, err := gitpreviewpublication.New(
		store, queue, routes, previewTarget(store, presets, controller.edgeHostID),
		controller.MoveIngress, state, previewIngressApply(operator),
	)
	if err != nil {
		return nil, err
	}
	withdrawal, err := gitpreviewcleanup.NewEdge(store, state, operator, queue)
	if err != nil {
		return nil, err
	}
	return &previewHostnames{Service: publication, Edge: withdrawal}, nil
}

func previewTarget(
	store hostbindings.Reader, presets *gitpreviewpreset.Repository, edgeHostID string,
) gitpreviewpublication.CaptureTarget {
	return func(ctx context.Context, operation gitpreview.HeadOperation, _ string, revision int64) (
		gitpreviewpublication.Target, error,
	) {
		preset, err := presets.Lookup(ctx, operation.Identity.TenantID, operation.Identity.ProjectID,
			operation.Profile.PresetID, revision)
		if err != nil {
			return gitpreviewpublication.Target{}, err
		}
		edge, err := hostbindings.ReadLocal(ctx, store, revision)
		if err != nil {
			return gitpreviewpublication.Target{}, err
		}
		if edge.Binding.HostID != edgeHostID {
			return gitpreviewpublication.Target{}, errs.New(
				errs.KindStateConflict,
				"The configured preview edge Host changed",
			)
		}
		guards := append(edge.Conditions, preset.Condition)
		return gitpreviewpublication.Target{HostID: edgeHostID, Port: preset.Preset.Port, Conditions: guards}, nil
	}
}

func previewIngressApply(operator *publicingressoperator.Operator) gitpreviewpublication.ApplyReviewed {
	return func(ctx context.Context, hostID string, revision int64, draft api.PublicIngressApplyRequest, key string,
		admission, forward []keyvalue.Condition, publish func(storage.Publication) (workqueue.Change, error),
	) (idempotency.IdempotencyResponse, error) {
		return operator.ApplyPublicIngressGuarded(ctx, hostID, revision, draft, key, publicingressoperator.GuardedApply{
			Admission: admission, Forward: forward, Publish: publish,
		})
	}
}
