package gitdeliveryoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (operator *Operator) AuthorizeManagedFetch(
	ctx context.Context, input gitdelivery.ManagedFetchAuthority, revision int64,
) ([]keyvalue.Condition, error) {
	return operator.delivery.AuthorizeManagedFetch(ctx, input, revision)
}
