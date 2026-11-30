package gitpreviewdelivery

import (
	"context"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (delivery *Delivery) RetireDelivery(ctx context.Context, operation gitpreview.CleanupOperation) (
	gitpreview.NativeReceipt, error,
) {
	if !strings.HasPrefix(operation.IdempotencyKey, "pr-preview.retire-delivery.") {
		return gitpreview.NativeReceipt{}, denied()
	}
	basis, err := delivery.previews.Read(ctx, operation.Identity)
	if err != nil {
		return gitpreview.NativeReceipt{}, err
	}
	state, found := basis.State()
	if !found || state.ServiceID != operation.ServiceID || state.EnvironmentID != operation.EnvironmentID ||
		state.Profile != operation.Profile || state.CleanupAttempt != operation.Attempt {
		return gitpreview.NativeReceipt{}, denied()
	}
	closing, err := basis.CleanupCondition(operation.Generation)
	if err != nil || !slices.Contains(operation.Conditions, closing) {
		return gitpreview.NativeReceipt{}, denied()
	}
	owner, guard, err := delivery.git.PreviewGeneration(ctx, operation.Identity.PreviewID(), operation.Generation)
	if err != nil {
		return gitpreview.NativeReceipt{}, err
	}
	if guard.ModRevision == 0 {
		return gitpreview.NativeReceipt{
			Status:     gitpreview.NativeCompleted,
			Conditions: []keyvalue.Condition{guard},
		}, nil
	}
	if owner.Target.ServiceID != state.ServiceID || owner.Target.EnvironmentID != state.EnvironmentID ||
		owner.Target.ProjectID != state.Identity.ProjectID || owner.Target.TenantID != state.Identity.TenantID {
		return gitpreview.NativeReceipt{}, denied()
	}
	guards := append(slices.Clone(operation.Conditions), guard)
	result, err := delivery.git.RetirePreviewRun(ctx, owner, guards)
	if err != nil {
		return gitpreview.NativeReceipt{}, err
	}
	if !result.Settled {
		return gitpreview.NativeReceipt{Status: gitpreview.NativePending}, nil
	}
	return gitpreview.NativeReceipt{Status: gitpreview.NativeCompleted,
		Conditions: append(result.Conditions, guard)}, nil
}
