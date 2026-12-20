package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// TransactBackingRecovery publishes one Backing Restore Task, its native
// Work and the complete reviewed cross-Environment fences in one transaction.
// A losing compare needs only a fresh preparation decision, so only an
// implicit image-selection guard requires a failure read from the same commit.
func (s *store) TransactBackingRecovery(ctx context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return keyvalue.TransactionResult{}, err
	}
	if len(conditions) == 0 || len(mutations) == 0 {
		return keyvalue.TransactionResult{}, errs.New(
			errs.KindValidationFailed,
			"Backing recovery publication requires compares and writes",
		)
	}
	compares := len(keyvalue.ImageSelectionConditions(ctx, conditions))
	if err := validateBackingServicePublicationOperationCounts(compares, len(mutations), compares-len(conditions)); err != nil {
		return keyvalue.TransactionResult{}, err
	}
	return s.transactWithFailureReads(ctx, conditions, mutations, imageFenceFailureRead)
}

// TransactDirectPostgresRestore preserves the full cross-Environment CAS for
// the closed Direct PostgreSQL restore decisions. The losing arm reads only
// the implicit image fence, since callers re-read exact authority on retry.
func (s *store) TransactDirectPostgresRestore(ctx context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return keyvalue.TransactionResult{}, err
	}
	compares := len(keyvalue.ImageSelectionConditions(ctx, conditions))
	if err := validateDirectPostgresRestoreOperationArms(compares, len(mutations), compares-len(conditions)); err != nil {
		return keyvalue.TransactionResult{}, err
	}
	return s.transactWithFailureReads(ctx, conditions, mutations, imageFenceFailureRead)
}

func validateDirectPostgresRestoreOperationArms(compares, writes, reads int) error {
	if compares <= 0 || writes <= 0 || reads < 0 ||
		max(compares, writes, reads) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		return errs.New(
			errs.KindValidationFailed,
			"Direct PostgreSQL restore exceeds the 256-operation per-arm transaction limit",
		)
	}
	return nil
}
