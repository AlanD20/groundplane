package gitdeliveryoperator

import (
	"context"
	"math"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// VerifyPreviewPolicy proves the proposed GitHub source before a preview
// Service exists. Only Tenant- or Project-owned Runners can serve it.
func (operator *Operator) VerifyPreviewPolicy(
	ctx context.Context, decision policy.Policy,
) ([]keyvalue.Condition, error) {
	if err := decision.Validate(); err != nil {
		return nil, err
	}
	if decision.Source.Generation > math.MaxInt64 {
		return nil, errs.New(errs.KindValidationFailed, "Preview connection generation is invalid")
	}
	build, source := decision.Delivery, decision.Source
	binding := gitdelivery.Binding{
		Target:       gitdelivery.Target{TenantID: decision.TenantID, ProjectID: decision.ProjectID},
		ConnectionID: source.ConnectionID, ConnectionScopeKind: source.ScopeKind, ConnectionScopeID: source.ScopeID,
		ConnectionGeneration: int64(
			source.Generation,
		), InstallationID: source.InstallationID, RepositoryID: source.RepositoryID,
		WorkflowID: build.WorkflowID, WorkflowRef: build.WorkflowRef, WorkflowCommit: build.WorkflowCommit,
		Branch: decision.BaseRef, Dockerfile: build.Dockerfile, BuildContext: build.BuildContext,
		RunnerLabel: build.RunnerLabel, RunnerGroup: build.RunnerGroup, RunnerGroupID: build.RunnerGroupID,
	}
	err := operator.withRepository(ctx, binding, func(client *githubapp.Client, scope githubapp.Scope) error {
		if err := client.VerifyPreviewSource(ctx, scope, decision.BaseRef); err != nil {
			return err
		}
		return verifyWorkflow(ctx, client, scope, binding)
	})
	if err != nil {
		return nil, err
	}
	registered, err := operator.registeredRunners(ctx, binding)
	if err != nil {
		return nil, err
	}
	var selected *registeredRunner
	for _, candidate := range registered {
		if candidate.provider.Status == "online" && candidate.selectedBy(binding) &&
			(selected == nil || candidate.provider.ID < selected.provider.ID) {
			selected = &candidate
		}
	}
	if selected == nil {
		return nil, errs.New(errs.KindStateConflict, "No online scoped Runner matches the preview policy")
	}
	return distinctConditions(selected.conditions)
}
