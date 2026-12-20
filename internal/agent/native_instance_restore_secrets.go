package agent

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) RegisterInstanceRestoreSecrets(attempt *agentpb.WorkAttemptIdentity,
	plan backingchange.Plan, effect backingchange.Effect, artifact []byte,
) error {
	exchange.mu.Lock()
	defer exchange.mu.Unlock()
	if exchange.closed {
		return errs.New(errs.KindStateConflict, "Backup credential session is closed")
	}
	return exchange.backupSecrets.RegisterInstanceRestore(attempt, exchange.identity, plan, effect, artifact)
}
