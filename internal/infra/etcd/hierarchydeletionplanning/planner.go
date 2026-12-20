package hierarchydeletionplanning

import (
	"context"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type membershipStore interface {
	Get(context.Context, string) (*keyvalue.GetResult, error)
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error)
	Transact(context.Context, []keyvalue.Condition, []keyvalue.Mutation) (keyvalue.TransactionResult, error)
}

type Planner struct {
	store membershipStore
}

func NewPlanner(store membershipStore) *Planner {
	return &Planner{store: store}
}
