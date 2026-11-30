package publicingress

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

// observeRetainedPromotion can finish a remote reload or enable whose owned
// listener and retained startup bytes already serve the exact candidate. The
// activation journal is the only writable state in this branch.
func (store *Store) observeRetainedPromotion(ctx context.Context, predecessor, candidate Receipt) (Receipt, error) {
	if !predecessor.Valid() || !candidate.Valid() || predecessor.RuntimeID != candidate.RuntimeID ||
		candidate.Revision <= predecessor.Revision || candidate.Digest == ingressexecution.WithdrawalDigest {
		return Receipt{}, conflict("remote ingress promotion receipts are invalid")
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
		return Receipt{}, conflict("remote ingress promotion has an unresolved reload")
	}
	if state.Candidate == nil {
		if state.Current.Receipt != predecessor && state.Current.Receipt != candidate {
			return Receipt{}, conflict("remote ingress promotion does not own the settled receipt")
		}
		return store.verify(ctx, state.Current)
	}
	if state.Current.Receipt != predecessor || state.Candidate.Receipt != candidate || state.Candidate.Withdraw {
		return Receipt{}, conflict("remote ingress promotion does not own the staged candidate")
	}
	startup, found, err := dir.read(StartupFilename, maximumConfigBytes)
	if err != nil {
		return Receipt{}, err
	}
	if !found || !bytes.Equal(startup, state.Candidate.JSON) {
		return Receipt{}, conflict("remote ingress promotion has no retained candidate startup proof")
	}
	receipt, err := store.verify(ctx, *state.Candidate)
	if err != nil {
		return Receipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	return receipt, dir.save(activation{Current: *state.Candidate})
}
