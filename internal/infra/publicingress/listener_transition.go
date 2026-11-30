package publicingress

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Withdraw stops the exact active listener after durably recording the typed
// candidate. Its receipt keeps the same container identity and does not encode
// a Caddy document.
func (store *Store) Withdraw(ctx context.Context, expected Receipt, revision int64) (Receipt, error) {
	if store.listener == nil || revision <= expected.Revision {
		return Receipt{}, conflict("public ingress listener withdrawal is unavailable")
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
	if state.Current.Receipt != expected || state.Current.Withdraw || state.Candidate != nil {
		return Receipt{}, conflict("public ingress withdrawal ownership changed or recovery is required")
	}
	if _, err := store.verify(ctx, state.Current); err != nil {
		return Receipt{}, err
	}
	next, err := captureWithdrawal(state.Current, revision)
	if err != nil {
		return Receipt{}, err
	}
	state.Candidate = &next
	if err := dir.save(state); err != nil {
		return Receipt{}, err
	}
	if err := store.listener.Stop(ctx, expected.RuntimeID); err != nil {
		return Receipt{}, err
	}
	if _, err := store.verify(ctx, next); err != nil {
		return Receipt{}, err
	}
	if err := dir.commit(next); err != nil {
		return Receipt{}, err
	}
	return next.Receipt, nil
}

// ObserveWithdrawal settles only the two exact states possible after an
// interrupted stop: the predecessor is still live, or the owned listener is
// stopped. It never issues another stop.
func (store *Store) ObserveWithdrawal(ctx context.Context, predecessor, candidate Receipt) (Receipt, error) {
	return store.reconcileWithdrawal(ctx, predecessor, candidate)
}

// RecoverWithdrawal uses the same independent runtime observation. Docker's
// completed stop is durable; replaying it is unnecessary and could hide an
// unrelated ownership change.
func (store *Store) RecoverWithdrawal(ctx context.Context, predecessor, candidate Receipt) (Receipt, error) {
	return store.reconcileWithdrawal(ctx, predecessor, candidate)
}

func (store *Store) reconcileWithdrawal(ctx context.Context, predecessor, candidate Receipt) (Receipt, error) {
	if store.listener == nil || candidate.RuntimeID != predecessor.RuntimeID ||
		candidate.Revision <= predecessor.Revision || candidate.Digest != ingressexecution.WithdrawalDigest {
		return Receipt{}, conflict("public ingress withdrawal receipts are invalid")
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
	if state.Candidate == nil {
		switch state.Current.Receipt {
		case candidate:
			if !state.Current.Withdraw {
				return Receipt{}, conflict("public ingress withdrawal receipt is not stopped")
			}
			return store.verify(ctx, state.Current)
		case predecessor:
			if state.Current.Withdraw {
				return Receipt{}, conflict("public ingress predecessor is unexpectedly withdrawn")
			}
			return store.verify(ctx, state.Current)
		default:
			return Receipt{}, conflict("public ingress withdrawal belongs to an older activation")
		}
	}
	if state.Current.Receipt != predecessor || state.Current.Withdraw ||
		state.Candidate.Receipt != candidate || !state.Candidate.Withdraw {
		return Receipt{}, conflict("public ingress withdrawal does not match the pending activation")
	}
	running, err := store.listener.Running(ctx, predecessor.RuntimeID)
	if err != nil {
		return Receipt{}, err
	}
	if running {
		if _, err := store.verify(ctx, state.Current); err != nil {
			return Receipt{}, err
		}
		if err := dir.commit(state.Current); err != nil {
			return Receipt{}, err
		}
		return predecessor, nil
	}
	if _, err := store.verify(ctx, *state.Candidate); err != nil {
		return Receipt{}, err
	}
	if err := dir.commit(*state.Candidate); err != nil {
		return Receipt{}, err
	}
	return candidate, nil
}

// Enable starts the same stopped listener on its existing bindings. Changing
// bindings requires a separate replacement transition and is not this path.
func (store *Store) Enable(ctx context.Context, expected Receipt, candidate Configuration,
	prepare func(context.Context) error,
) (Receipt, error) {
	if store.listener == nil || expected.Digest != ingressexecution.WithdrawalDigest {
		return Receipt{}, conflict("public ingress listener enable is unavailable")
	}
	next, err := capture(candidate)
	if err != nil {
		return Receipt{}, err
	}
	if next.RuntimeID != expected.RuntimeID || next.Revision <= expected.Revision {
		return Receipt{}, conflict("public ingress enable does not follow the stopped listener")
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
	if state.Current.Receipt != expected || !state.Current.Withdraw || state.Candidate != nil {
		return Receipt{}, conflict("public ingress enable ownership changed or recovery is required")
	}
	if _, err := store.verify(ctx, state.Current); err != nil {
		return Receipt{}, err
	}
	if prepare != nil {
		if err := prepare(ctx); err != nil {
			return Receipt{}, err
		}
	}
	state.Candidate = &next
	if err := dir.save(state); err != nil {
		return Receipt{}, err
	}
	if err := dir.replace(StartupFilename, next.JSON); err != nil {
		return Receipt{}, err
	}
	if err := store.listener.Start(ctx, expected.RuntimeID); err != nil {
		return Receipt{}, err
	}
	if _, err := store.verify(ctx, next); err != nil {
		return Receipt{}, err
	}
	if err := dir.commit(next); err != nil {
		return Receipt{}, err
	}
	return next.Receipt, nil
}

func (store *Store) ObserveEnable(ctx context.Context, predecessor, candidate Receipt) (Receipt, error) {
	return store.reconcileEnable(ctx, predecessor, candidate, false)
}

func (store *Store) RecoverEnable(ctx context.Context, predecessor, candidate Receipt) (Receipt, error) {
	return store.reconcileEnable(ctx, predecessor, candidate, true)
}

func (store *Store) reconcileEnable(
	ctx context.Context, predecessor, candidate Receipt, recover bool,
) (Receipt, error) {
	if store.listener == nil || predecessor.Digest != ingressexecution.WithdrawalDigest ||
		candidate.RuntimeID != predecessor.RuntimeID || candidate.Revision <= predecessor.Revision {
		return Receipt{}, conflict("public ingress enable receipts are invalid")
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
	if state.Candidate == nil {
		switch state.Current.Receipt {
		case candidate:
			if state.Current.Withdraw {
				return Receipt{}, conflict("public ingress enabled receipt is stopped")
			}
			return store.verify(ctx, state.Current)
		case predecessor:
			if !state.Current.Withdraw {
				return Receipt{}, conflict("public ingress disabled predecessor is live")
			}
			return store.verify(ctx, state.Current)
		default:
			return Receipt{}, conflict("public ingress enable belongs to an older activation")
		}
	}
	if state.Current.Receipt != predecessor || !state.Current.Withdraw ||
		state.Candidate.Receipt != candidate || state.Candidate.Withdraw {
		return Receipt{}, conflict("public ingress enable does not match the pending activation")
	}
	running, err := store.listener.Running(ctx, predecessor.RuntimeID)
	if err != nil {
		return Receipt{}, err
	}
	if running {
		if _, err := store.verify(ctx, *state.Candidate); err == nil {
			if err := dir.commit(*state.Candidate); err != nil {
				return Receipt{}, err
			}
			return candidate, nil
		} else if !recover {
			return Receipt{}, err
		}
		if err := store.listener.Stop(ctx, predecessor.RuntimeID); err != nil {
			return Receipt{}, err
		}
	}
	// A failed enable already replaced the retained startup bytes before the
	// listener was started. Restore the stopped predecessor before settling it,
	// otherwise a later external start could serve the rejected candidate.
	if err := dir.replace(StartupFilename, state.Current.JSON); err != nil {
		return Receipt{}, err
	}
	if err := dir.commit(state.Current); err != nil {
		return Receipt{}, err
	}
	return predecessor, nil
}

func captureWithdrawal(current recordedConfig, revision int64) (recordedConfig, error) {
	if current.Withdraw || revision <= current.Revision || !validRuntimeID(current.RuntimeID) {
		return recordedConfig{}, errs.New(errs.KindValidationFailed, "public ingress withdrawal identity is invalid")
	}
	raw, err := canonicalObject(current.JSON)
	if err != nil {
		return recordedConfig{}, err
	}
	return recordedConfig{
		Receipt: Receipt{RuntimeID: current.RuntimeID, Revision: revision, Digest: ingressexecution.WithdrawalDigest},
		JSON:    raw, Withdraw: true,
	}, nil
}
