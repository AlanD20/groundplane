package publicingress

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func normalizeForState(state storage.State, desired Desired) (Desired, error) {
	desired = normalize(desired)
	if desired.Enabled {
		return desired, nil
	}
	if len(desired.RouteIDs) != 0 {
		return Desired{}, errs.New(
			errs.KindValidationFailed,
			"public ingress must withdraw all Routes before disabling the listener",
		)
	}
	if state.Applied == nil {
		return desired, nil
	}
	addresses := state.Applied.Desired.Addresses
	if len(desired.Addresses) == 0 {
		desired.Addresses = slices.Clone(addresses)
	}
	if !slices.Equal(desired.Addresses, addresses) {
		return Desired{}, conflict("public ingress cannot change listener addresses while disabling")
	}
	return desired, nil
}

func captureWithdrawal(
	state storage.State, reviewedRevision, revision int64, desired Desired,
) (storage.Publication, []keyvalue.Condition, error) {
	applied := state.Applied
	if applied == nil || state.Active == nil || !applied.Desired.Enabled ||
		len(applied.Desired.RouteIDs) != 0 || len(applied.Claims) != 0 ||
		!slices.Equal(desired.Addresses, applied.Desired.Addresses) {
		return storage.Publication{}, nil, conflict(
			"public ingress must apply an empty Route set before disabling the listener",
		)
	}
	item := storage.Publication{
		Revision: revision, Desired: desired, Digest: ingressexecution.WithdrawalDigest,
		ReviewedRevision: reviewedRevision, Withdraw: true,
	}
	review, err := json.Marshal(struct {
		HostID   string
		Revision int64
		Desired  Desired
		Withdraw bool
		Applied  int64
		Active   storage.Receipt
	}{state.HostID, reviewedRevision, desired, true, applied.Revision, *state.Active})
	if err != nil {
		return storage.Publication{}, nil, errs.Wrap(errs.KindInternal, err)
	}
	item.ReviewToken = strings.TrimPrefix(storage.Digest(review), "sha256:")
	return item, nil, nil
}
