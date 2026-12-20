package agentworkjournal

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// BeginBackingChange durably registers the exact accepted Start before
// the worker runs restore effects. It grants no effects or replacements; those
// remain governed by the Controller cutover and its recorded dispatch claims.
func (journal *Journal) BeginBackingChange(ctx context.Context, attempt workexecution.Attempt) error {
	if attempt.Executor.Executor != workexecution.Agent || attempt.Direction != workexecution.Forward {
		return invalid()
	}
	_, _, err := journal.beginStandalone(ctx, attempt, func(record *attemptRecord) **standaloneRecord {
		return &record.BackingChangePostgres
	})
	return err
}
