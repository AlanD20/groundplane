package hostcommands

import (
	"context"
	"io"

	"github.com/AlanD20/groundplane/internal/infra/docker/operatorrootdisk"
)

const OperatorRootDiskArgument = operatorrootdisk.HelperArgument

func RunOperatorRootDisk(ctx context.Context, output io.Writer) error {
	return operatorrootdisk.WriteHostRootUsage(ctx, output)
}
