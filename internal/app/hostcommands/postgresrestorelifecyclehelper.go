package hostcommands

import (
	"context"
	"io"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

const PostgresRestoreLifecycleHelperArgument = composehelper.PostgresRestoreLifecycleHelperCommand

func RunPostgresRestoreLifecycleHelper(
	ctx context.Context,
	input io.Reader,
	output io.Writer,
	volumeRoot string,
) error {
	return composehelper.RunPostgresRestoreLifecycleHelper(ctx, runner.New(nil), input, output, volumeRoot)
}
