package publicingress

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) captureListenerWithdrawal(
	ctx context.Context, state storage.State, reviewedRevision, revision int64, desired Desired,
) (storage.Publication, []keyvalue.Condition, error) {
	item, guards, err := captureWithdrawal(state, reviewedRevision, revision, desired)
	if err != nil || state.Applied.Remote == nil {
		return item, guards, err
	}
	if !state.RemoteWithdrawalPredecessor() || service.authority == nil {
		return storage.Publication{}, nil, conflict(
			"remote ingress requires an exact active empty publication before withdrawing",
		)
	}
	source, err := service.authority.Capture(ctx, state.HostID, desired)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	guards, err = validateCapture(state.HostID, desired, source)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	item.Remote = source.Remote.Clone()
	item.ForwardGuards, err = remotePublicationGuards(state, item, source, guards)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	sealed, err := json.Marshal(struct {
		Withdrawal string                            `json:"withdrawal_review_token"`
		Remote     *ingressexecution.RemoteAuthority `json:"remote_authority"`
	}{Withdrawal: item.ReviewToken, Remote: item.Remote})
	if err != nil {
		return storage.Publication{}, nil, errs.Wrap(errs.KindInternal, err)
	}
	item.ReviewToken = strings.TrimPrefix(storage.Digest(sealed), "sha256:")
	return item, guards, nil
}
