package agentworkjournal

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BeginManagedPostgresProvision retains the accepted Start and any pending
// terminal report. The Controller owns all provisioning effect grants.
func (journal *Journal) BeginManagedPostgresProvision(
	ctx context.Context,
	attempt workexecution.Attempt,
) (*agentpb.AgentMessage, error) {
	if attempt.Executor.Executor != workexecution.Agent ||
		attempt.Direction != workexecution.Forward && attempt.Direction != workexecution.Recovery {
		return nil, invalid()
	}
	_, pending, err := journal.beginStandalone(ctx, attempt, func(record *attemptRecord) **standaloneRecord {
		return &record.ManagedPostgresProvision
	})
	return pending, err
}
