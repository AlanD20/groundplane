package keyvalue

import "github.com/AlanD20/groundplane/pkg/errs"

const maxExactGuards = 16

// MergeExactGuards adds a bounded set of caller-owned exact comparisons. When
// native and caller evidence overlap, both must select the same revision.
func MergeExactGuards(conditions, guards []Condition) ([]Condition, error) {
	if len(guards) == 0 {
		return conditions, nil
	}
	if len(guards) > maxExactGuards {
		return nil, errs.New(errs.KindValidationFailed, "Too many mutation authority comparisons")
	}
	selected := make(map[string]Condition, len(conditions)+len(guards))
	for _, condition := range conditions {
		selected[condition.Key] = condition
	}
	merged := append(make([]Condition, 0, len(conditions)+len(guards)), conditions...)
	for _, guard := range guards {
		if guard.Key == "" || guard.Prefix || guard.ModRevision < 0 {
			return nil, errs.New(errs.KindValidationFailed, "Mutation authority requires an exact comparison")
		}
		if existing, found := selected[guard.Key]; found {
			if existing != guard {
				return nil, exactGuardConflict()
			}
			continue
		}
		selected[guard.Key] = guard
		merged = append(merged, guard)
	}
	return merged, nil
}

// CheckExactGuardFailure distinguishes caller revocation from a native write
// race. Transaction failure values retain the merged comparison order.
func CheckExactGuardFailure(conditions, guards []Condition, values []*KeyValue) error {
	if len(guards) == 0 {
		return nil
	}
	if len(values) != len(conditions) {
		return errs.New(errs.KindInternal, "Mutation authority comparison evidence is incomplete")
	}
	for _, guard := range guards {
		for index, condition := range conditions {
			if guard == condition {
				if !ConditionMatchesRead(guard, values[index]) {
					return exactGuardConflict()
				}
				break
			}
		}
	}
	return nil
}

func exactGuardConflict() error {
	return errs.New(errs.KindStateConflict, "Mutation authority changed")
}
