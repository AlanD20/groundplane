package publicingress

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

// ObserveRetained verifies an exact receipt without altering the edge process
// or configuration. An exactly staged and observed effect can settle only
// the retained activation journal.
func (local *Local) ObserveRetained(ctx context.Context, plan ingressexecution.Plan) (ingressexecution.Report, error) {
	options, err := local.plan(ctx, plan)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	expectedID := ""
	if plan.Predecessor != nil {
		expectedID = plan.Predecessor.RuntimeID
	}
	identity, err := inspectInstallation(ctx, options, expectedID, nil)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	store, err := local.store(identity, nil)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	candidate := Receipt{RuntimeID: identity.RuntimeID, Revision: plan.Revision, Digest: plan.Digest}
	if plan.Withdraw {
		receipt, err := store.observeRetainedWithdrawal(ctx, Receipt(*plan.Predecessor), candidate)
		if err != nil {
			return ingressexecution.Report{}, err
		}
		return localReport(plan, receipt)
	}
	if plan.Predecessor != nil {
		predecessor := Receipt(*plan.Predecessor)
		if plan.Remote == nil {
			return local.observeReport(ctx, store, plan, candidate, predecessor)
		}
		receipt, err := store.observeRetainedPromotion(ctx, predecessor, candidate)
		if err != nil {
			return ingressexecution.Report{}, err
		}
		return localReport(plan, receipt)
	}
	return local.observeReport(ctx, store, plan, candidate)
}

func (store *Store) observeRetainedWithdrawal(ctx context.Context, predecessor, candidate Receipt) (Receipt, error) {
	if store.listener == nil || candidate.RuntimeID != predecessor.RuntimeID ||
		candidate.Revision <= predecessor.Revision || candidate.Digest != ingressexecution.WithdrawalDigest {
		return Receipt{}, conflict("remote ingress withdrawal receipts are invalid")
	}
	dir, err := store.open(ctx)
	if err != nil {
		return Receipt{}, err
	}
	defer dir.close()
	state, err := dir.requireState()
	if err != nil {
		return Receipt{}, err
	}
	_, pendingReload, err := dir.read(reloadMarker, 512)
	if err != nil {
		return Receipt{}, err
	}
	if pendingReload || state.Restoring {
		return Receipt{}, conflict("remote ingress withdrawal has an unresolved reload")
	}
	if state.Candidate == nil {
		if state.Current.Receipt != predecessor && state.Current.Receipt != candidate {
			return Receipt{}, conflict("remote ingress withdrawal does not own the settled receipt")
		}
		return store.verify(ctx, state.Current)
	}
	if state.Current.Receipt != predecessor || state.Current.Withdraw ||
		state.Candidate.Receipt != candidate || !state.Candidate.Withdraw || !bytes.Equal(state.Current.JSON, state.Candidate.JSON) {
		return Receipt{}, conflict("remote ingress withdrawal does not own the staged stop")
	}
	receipt, err := store.verify(ctx, *state.Candidate)
	if err != nil {
		return Receipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	// requireState verified the startup bytes. Journal settlement must not
	// republish them or repeat the Docker stop.
	return receipt, dir.save(activation{Current: *state.Candidate})
}
