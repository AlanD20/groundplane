// Package gitpreviewdelivery binds the PR lifecycle to trusted native Git delivery.
package gitpreviewdelivery

import (
	"context"
	"math"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/gitpreviewbuild"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BuildPlan comes from the exact reviewed policy and closed native target
// capture. Evidence must cover the preview-only Service/Environment configuration,
// including inherited values, attached resources and the Environment lease.
type BuildPlan struct {
	Build               gitpreviewbuild.Config
	BaseRef             string
	Conditions          []keyvalue.Condition
	AdmissionConditions []keyvalue.Condition
}

type CaptureTarget func(ctx context.Context, operation gitpreview.HeadOperation, serviceID string) (BuildPlan, error)

type Serving interface {
	PreviewServing(context.Context, gitdelivery.Run) ([]keyvalue.Condition, error)
}

type Delivery struct {
	previews *gitpreview.Repository
	git      *gitdelivery.Service
	serving  Serving
	capture  CaptureTarget
}

var _ gitpreview.Delivery = (*Delivery)(nil)

func New(
	previews *gitpreview.Repository,
	git *gitdelivery.Service,
	serving Serving,
	capture CaptureTarget,
) (*Delivery, error) {
	if previews == nil || git == nil || serving == nil || capture == nil {
		return nil, errs.New(errs.KindInternal, "PR Preview Delivery owners are required")
	}
	return &Delivery{previews: previews, git: git, serving: serving, capture: capture}, nil
}

func (delivery *Delivery) EnsureRelease(ctx context.Context, operation gitpreview.HeadOperation,
	serviceID string,
) (gitpreview.ReleaseReceipt, error) {
	owner, plan, err := delivery.authorizeHead(ctx, operation, serviceID)
	if err != nil {
		return gitpreview.ReleaseReceipt{}, err
	}
	guards := append(slices.Clone(operation.Conditions), plan.Conditions...)
	admission := append(slices.Clone(guards), plan.AdmissionConditions...)
	binding := bindingFor(operation, owner.Target, plan)
	if err := delivery.git.EnsurePreviewBinding(ctx, owner, binding, admission); err != nil {
		return gitpreview.ReleaseReceipt{}, err
	}
	current, err := delivery.git.PreviewCurrent(ctx, owner)
	if err != nil {
		return gitpreview.ReleaseReceipt{}, err
	}
	if current.Run.ID != "" && current.Source.HeadRevision != operation.HeadRevision {
		if current.Source.HeadRevision > operation.HeadRevision {
			return gitpreview.ReleaseReceipt{}, denied()
		}
		retired, err := delivery.git.RetirePreviewRun(ctx, owner, guards)
		if err != nil || !retired.Settled {
			return releasePending(), err
		}
	}
	if current.Run.ID == "" || current.Source.HeadRevision != operation.HeadRevision {
		run, err := delivery.git.BeginVerifiedPreview(ctx, gitdelivery.PreviewSource{
			Owner: owner, HeadRevision: operation.HeadRevision, Commit: operation.HeadSHA, Conditions: guards,
		}, operation.IdempotencyKey, plan.AdmissionConditions)
		if err != nil {
			return gitpreview.ReleaseReceipt{}, err
		}
		if run.ID == "" {
			return gitpreview.ReleaseReceipt{}, denied()
		}
		return releasePending(), nil
	}
	if current.Source.Commit != operation.HeadSHA || !current.Run.Binding.Equal(binding) {
		return gitpreview.ReleaseReceipt{}, denied()
	}
	return delivery.releaseReceipt(ctx, current)
}

func (delivery *Delivery) releaseReceipt(ctx context.Context, current gitdelivery.PreviewSnapshot) (
	gitpreview.ReleaseReceipt, error,
) {
	run := current.Run
	switch run.Phase {
	case gitdelivery.Succeeded:
		proof, err := delivery.serving.PreviewServing(ctx, run)
		if err != nil {
			return gitpreview.ReleaseReceipt{}, err
		}
		if len(proof) == 0 {
			return gitpreview.ReleaseReceipt{}, denied()
		}
		return gitpreview.ReleaseReceipt{
			NativeReceipt: gitpreview.NativeReceipt{
				Status: gitpreview.NativeCompleted, Conditions: append(current.Conditions, proof...),
			},
			ServiceID: run.Binding.ServiceID, HeadSHA: run.Commit, ImageDigest: run.ImageDigest, DeploymentID: run.ReleaseID,
		}, nil
	case gitdelivery.Failed, gitdelivery.Attention, gitdelivery.Superseded:
		return gitpreview.ReleaseReceipt{NativeReceipt: gitpreview.NativeReceipt{
			Status: gitpreview.NativeFailed, Conditions: current.Conditions,
		}}, nil
	default:
		_, err := delivery.git.Advance(ctx, run.ID)
		return releasePending(), err
	}
}

func (delivery *Delivery) authorizeHead(ctx context.Context, operation gitpreview.HeadOperation, serviceID string,
) (gitdelivery.PreviewOwner, BuildPlan, error) {
	if operation.ConnectionGeneration == 0 || operation.ConnectionGeneration > math.MaxInt64 ||
		!strings.HasPrefix(operation.IdempotencyKey, "pr-preview.release.") {
		return gitdelivery.PreviewOwner{}, BuildPlan{}, denied()
	}
	basis, err := delivery.previews.Read(ctx, operation.Identity)
	if err != nil {
		return gitdelivery.PreviewOwner{}, BuildPlan{}, err
	}
	state, found := basis.State()
	if !found || state.ServiceID != serviceID || state.EnvironmentID != operation.EnvironmentID ||
		state.RouteID != operation.RouteID || state.HeadSHA != operation.HeadSHA || state.Profile != operation.Profile ||
		state.ConnectionGeneration != operation.ConnectionGeneration || state.PolicyRevision != operation.PolicyRevision {
		return gitdelivery.PreviewOwner{}, BuildPlan{}, denied()
	}
	head, err := basis.OpenCondition(operation.Generation, operation.HeadRevision)
	if err != nil || !slices.Contains(operation.Conditions, head) {
		return gitdelivery.PreviewOwner{}, BuildPlan{}, denied()
	}
	generation, err := basis.GenerationCondition(operation.Generation)
	if err != nil || !slices.Contains(operation.Conditions, generation) {
		return gitdelivery.PreviewOwner{}, BuildPlan{}, denied()
	}
	plan, err := delivery.capture(ctx, operation, serviceID)
	if err != nil {
		return gitdelivery.PreviewOwner{}, BuildPlan{}, err
	}
	if plan.Build.Validate() != nil || len(plan.Conditions) == 0 {
		return gitdelivery.PreviewOwner{}, BuildPlan{}, denied()
	}
	owner := gitdelivery.PreviewOwner{
		Target: gitdelivery.Target{TenantID: state.Identity.TenantID, ProjectID: state.Identity.ProjectID,
			EnvironmentID: state.EnvironmentID, ServiceID: state.ServiceID},
		PreviewID: state.Identity.PreviewID(), Generation: state.Generation,
	}
	return owner, plan, nil
}

func bindingFor(operation gitpreview.HeadOperation, target gitdelivery.Target, plan BuildPlan) gitdelivery.Binding {
	source, build := operation.Identity, plan.Build
	return gitdelivery.Binding{
		Target: target, ConnectionID: source.ConnectionID,
		ConnectionScopeKind: source.Connection.Kind, ConnectionScopeID: source.Connection.ID,
		ConnectionGeneration: int64(operation.ConnectionGeneration), InstallationID: source.InstallationID,
		RepositoryID: source.RepositoryID, Branch: plan.BaseRef,
		WorkflowID: build.WorkflowID, WorkflowRef: build.WorkflowRef, WorkflowCommit: build.WorkflowCommit,
		Dockerfile: build.Dockerfile, BuildContext: build.BuildContext,
		RunnerLabel: build.RunnerLabel, RunnerGroup: build.RunnerGroup, RunnerGroupID: build.RunnerGroupID,
	}
}

func releasePending() gitpreview.ReleaseReceipt {
	return gitpreview.ReleaseReceipt{NativeReceipt: gitpreview.NativeReceipt{Status: gitpreview.NativePending}}
}

func denied() error {
	return errs.New(errs.KindStateConflict, "PR preview delivery no longer owns its exact head")
}
