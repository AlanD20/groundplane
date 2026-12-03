//go:build !linux

package operatorrootdisk

import (
	"context"
	"io"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func WriteHostRootUsage(context.Context, io.Writer) error {
	return errs.New(errs.KindRequestUnavailable, "root filesystem diagnosis requires Linux")
}
