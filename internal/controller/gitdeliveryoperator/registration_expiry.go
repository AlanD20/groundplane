package gitdeliveryoperator

import (
	"context"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (operator *Operator) RunRegistrationExpiry(ctx context.Context, logger *slog.Logger) error {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		at := time.Now().UTC()
		pending, err := operator.connections.DueRegistrations(ctx, at, githubconnection.MaximumRegistrationSweep)
		if err != nil && ctx.Err() == nil {
			logger.Warn("GitHub App registration expiry could not read pending registrations")
		}
		for _, due := range pending {
			settled, err := operator.connections.ExpireRegistration(ctx, due.Identity, due.Revision, at)
			wipeRegistration(settled.Record)
			kind, _ := errs.KindOf(err)
			if err != nil && ctx.Err() == nil && kind != errs.KindStateConflict && kind != errs.KindRequestNotFound {
				logger.Warn(
					"GitHub App registration expiry could not settle a pending registration",
					"registration_id",
					due.Identity.ID,
				)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
