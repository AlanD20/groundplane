package gitdeliveryoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (operator *Operator) AuthorizeManagedDeploy(
	ctx context.Context, input gitdelivery.ManagedDeployAuthority, revision int64,
) ([]keyvalue.Condition, error) {
	return operator.delivery.AuthorizeManagedDeploy(ctx, input, revision)
}
