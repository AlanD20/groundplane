package runtimeconfiguration

import (
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// EmptySnapshotCondition authenticates a retained snapshot at the caller's
// fixed revision and fences the immutable manifest in its transaction.
func (repository *Repository) EmptySnapshotCondition(ctx context.Context, reference Reference,
	revision int64,
) (Condition, error) {
	manifest, guard, err := repository.loadManifest(ctx, reference, revision)
	if err != nil {
		return Condition{}, err
	}
	if len(manifest.Members) != 0 {
		return Condition{}, errs.New(errs.KindStateConflict, "retained runtime configuration contains files")
	}
	return guard, nil
}
