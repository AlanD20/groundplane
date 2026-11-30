package buildcredentials

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func mergeConditions(left, right []keyvalue.Condition) ([]keyvalue.Condition, error) {
	group := make([]keyvalue.Condition, 0, len(left)+len(right))
	type scope struct {
		key    string
		prefix bool
	}
	seen := make(map[scope]int64, cap(group))
	for _, conditions := range [][]keyvalue.Condition{left, right} {
		for _, condition := range conditions {
			if condition.Key == "" || condition.ModRevision < 0 || condition.Prefix && condition.ModRevision != 0 {
				return nil, denied()
			}
			key := scope{condition.Key, condition.Prefix}
			if previous, exists := seen[key]; exists {
				if previous != condition.ModRevision {
					return nil, errs.New(
						errs.KindStateConflict,
						"build job authorization changed while it was being verified",
					)
				}
				continue
			}
			seen[key] = condition.ModRevision
			group = append(group, condition)
		}
	}
	return group, nil
}

func (service *Service) checkConditions(ctx context.Context, conditions []keyvalue.Condition) error {
	keys := make([]string, 0, len(conditions))
	points := make([]keyvalue.Condition, 0, len(conditions))
	for _, condition := range conditions {
		if !condition.Prefix {
			keys = append(keys, condition.Key)
			points = append(points, condition)
		}
	}
	result, err := service.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys})
	if err != nil {
		return err
	}
	if result == nil || result.ReadRevision <= 0 || len(result.Values) != len(keys) {
		return denied()
	}
	defer keyvalue.ClearValues(result.Values)
	for index, value := range result.Values {
		expected := points[index]
		if value == nil {
			if expected.ModRevision != 0 {
				return denied()
			}
			continue
		}
		if value.Key != expected.Key || value.ModRevision <= 0 || value.ModRevision != expected.ModRevision {
			return denied()
		}
	}
	for _, condition := range conditions {
		if !condition.Prefix {
			continue
		}
		read, err := service.store.Range(ctx, keyvalue.RangeRequest{
			Prefix: condition.Key, Limit: 1, Revision: result.ReadRevision,
		})
		if err != nil {
			return err
		}
		if read == nil {
			return denied()
		}
		empty := read.ReadRevision == result.ReadRevision && !read.More && len(read.Values) == 0
		keyvalue.ClearRangeValues(read.Values)
		if !empty {
			return denied()
		}
	}
	return nil
}
