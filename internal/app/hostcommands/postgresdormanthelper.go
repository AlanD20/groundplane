package hostcommands

import (
	"context"
	"io"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

const PostgresDormantHelperArgument = composehelper.PostgresDormantHelperCommand

func RunPostgresDormantHelper(ctx context.Context, input io.Reader, output io.Writer, volumeRoot string) error {
	return composehelper.RunPostgresDormantHelper(ctx, runner.New(nil), input, output, volumeRoot)
}
