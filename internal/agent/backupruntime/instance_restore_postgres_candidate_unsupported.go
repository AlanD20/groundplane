//go:build !linux

package backupruntime

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func observePostgresInstanceCandidateInodes(
	context.Context,
	*instancestage.Stage,
) (postgresInstanceCandidateInodes, error) {
	return postgresInstanceCandidateInodes{}, errs.New(
		errs.KindNotImplemented,
		"PostgreSQL instance Restore staging requires Linux",
	)
}
