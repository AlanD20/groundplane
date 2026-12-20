package backingchange

import "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"

// JoinPostgresCredentialReadConditions combines independently captured native
// read authorities into one bounded MVCC check. Every source must select the
// same revision where their authority overlaps.
func JoinPostgresCredentialReadConditions(groups ...[]keyvalue.Condition) ([]keyvalue.Condition, error) {
	return joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumOperations, groups...)
}

func joinPostgresReplicationStandbyConditions(groups ...[]keyvalue.Condition) ([]keyvalue.Condition, error) {
	return joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, groups...)
}

func joinPostgresCredentialReadConditionsWithin(
	limit int,
	groups ...[]keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	selected := make(map[string]keyvalue.Condition)
	var joined []keyvalue.Condition
	for _, group := range groups {
		for _, current := range group {
			if current.Key == "" || current.Prefix || current.ModRevision < 0 {
				return nil, conflict("PostgreSQL credential authority requires exact comparisons")
			}
			if old, exists := selected[current.Key]; exists {
				if current != old {
					return nil, conflict("PostgreSQL credential authority changed between reads")
				}
				continue
			}
			if len(joined) == limit {
				return nil, conflict("PostgreSQL credential authority exceeds the atomic read bound")
			}
			selected[current.Key] = current
			joined = append(joined, current)
		}
	}
	return joined, nil
}
