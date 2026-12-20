package hostcommands

import (
	"context"
	"io"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const MySQLDormantHelperArgument = composehelper.MySQLDormantHelperCommand

func RunMySQLDormantHelper(ctx context.Context, input io.Reader, output io.Writer, volumeRoot string) error {
	storage, err := mysqlrestorecandidate.New()
	if err != nil {
		return err
	}
	runErr := composehelper.RunMySQLDormantHelper(ctx, runner.New(nil), input, output, volumeRoot, storage)
	if closeErr := storage.Close(); closeErr != nil {
		return errs.WrapJoined(errs.KindStorageUnavailable, runErr, closeErr)
	}
	return runErr
}
