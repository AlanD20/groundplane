package gitpreview

import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const ownedKind = "git-preview-owned"
const ownedPrefix = workqueue.PreviewOwnerPrefix

func ownedKey(identity Identity) string { return ownedPrefix + identity.PreviewID() }

func (snapshot Snapshot) retainTasksCondition() (keyvalue.Condition, error) {
	if snapshot.ownedRevision <= 0 || !owned(snapshot.state) {
		return keyvalue.Condition{}, stateConflict()
	}
	return keyvalue.Condition{Key: ownedKey(snapshot.identity), ModRevision: snapshot.ownedRevision}, nil
}
func owned(state State) bool { return state.Generation > 0 && state.Phase != PhaseRetired }

func decodeOwned(row keyvalue.KeyValue) (Identity, error) {
	identity, err := recordcodec.Decode[Identity](row.Value, ownedKind)
	if err != nil || !identity.valid() || row.Key != ownedKey(identity) || row.ModRevision <= 0 {
		return Identity{}, corruptPreview()
	}
	return identity, nil
}

// ListOwned remains discoverable after policy/credential revocation and until
// exact native cleanup retires a generation. Listing carries no effect rights.
func (repository *Repository) ListOwned(ctx context.Context, after string, limit int64) ([]Identity, string, error) {
	if after != "" {
		id, matches := strings.CutPrefix(after, ownedPrefix)
		value, err := hex.DecodeString(id)
		if !matches || err != nil || len(value) != 32 || hex.EncodeToString(value) != id {
			return nil, "", errs.New(errs.KindValidationFailed, "PR preview cursor is invalid")
		}
	}
	if limit < 1 || limit > 16 {
		return nil, "", errs.New(errs.KindValidationFailed, "PR preview discovery limit is invalid")
	}
	page, err := repository.store.Range(
		ctx,
		keyvalue.RangeRequest{Prefix: ownedPrefix, StartExclusive: after, Limit: limit},
	)
	if err != nil {
		return nil, "", err
	}
	if page == nil || page.ReadRevision <= 0 || int64(len(page.Values)) > limit ||
		(page.More && len(page.Values) == 0) {
		return nil, "", corruptPreview()
	}
	identities := make([]Identity, 0, len(page.Values))
	for _, row := range page.Values {
		identity, err := decodeOwned(row)
		if err != nil || row.ModRevision > page.ReadRevision || row.Key <= after {
			return nil, "", corruptPreview()
		}
		identities = append(identities, identity)
		after = row.Key
	}
	if !page.More {
		after = ""
	}
	return identities, after, nil
}
