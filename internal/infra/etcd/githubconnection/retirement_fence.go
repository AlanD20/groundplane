package githubconnection

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RetirementFence positively proves that an exact previously owned App
// generation was removed, revoked, or replaced. Authorization errors and
// unavailable credentials do not establish retirement.
func (repository *Repository) RetirementFence(
	ctx context.Context,
	scope Scope,
	id string,
	generation uint64,
	at int64,
) ([]keyvalue.Condition, error) {
	if err := verifyLookup(ctx, scope, id); err != nil {
		return nil, err
	}
	if generation == 0 || at <= 0 {
		return nil, errs.New(errs.KindValidationFailed, "GitHub connection retirement requires exact provenance")
	}
	key := connectionKey(scope, id)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: at})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != at || len(read.Values) != 1 {
		return nil, corruption()
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil {
		return []keyvalue.Condition{{Key: key}}, nil
	}
	current, err := readMetadata(read.Values[0], scope, id, at)
	if err != nil {
		return nil, err
	}
	if current.Record.Generation < generation {
		return nil, corruption()
	}
	if current.Record.Generation > generation || current.Record.RevokedAt != nil {
		return []keyvalue.Condition{{Key: key, ModRevision: current.Revision}}, nil
	}
	return nil, nil
}
