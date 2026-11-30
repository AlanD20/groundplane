package keyvalue

import (
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// CheckExactConditions diagnoses stale point comparisons before admission. The
// caller must still include them in the transaction that grants the effect.
func CheckExactConditions(ctx context.Context, reader interface {
	GetMany(context.Context, GetManyRequest) (*GetManyResult, error)
}, conditions []Condition, revision int64) error {
	if len(conditions) == 0 {
		return nil
	}
	if len(conditions) > MaximumOperations || revision < 0 {
		return errs.New(errs.KindValidationFailed, "exact authority comparisons exceed the supported boundary")
	}
	keys := make([]string, len(conditions))
	for i, condition := range conditions {
		if condition.Key == "" || condition.ModRevision < 0 || condition.Prefix {
			return errs.New(errs.KindValidationFailed, "effect authority requires an exact key revision")
		}
		keys[i] = condition.Key
	}
	read, err := reader.GetMany(ctx, GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return err
	}
	if read == nil {
		return errs.New(errs.KindInternal, "exact authority read was incomplete")
	}
	defer ClearValues(read.Values)
	if len(read.Values) != len(keys) || read.ReadRevision <= 0 || revision != 0 && read.ReadRevision != revision {
		return errs.New(errs.KindInternal, "exact authority read was inconsistent")
	}
	for i, condition := range conditions {
		if !ConditionMatchesRead(condition, read.Values[i]) {
			return errs.New(errs.KindStateConflict, "the captured authority changed before the operation")
		}
	}
	return nil
}
