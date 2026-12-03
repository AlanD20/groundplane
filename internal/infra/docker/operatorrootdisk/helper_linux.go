package operatorrootdisk

import (
	"context"
	"encoding/json"
	"io"
	"math"

	contract "github.com/AlanD20/groundplane/internal/common/operatorrootdisk"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func WriteHostRootUsage(ctx context.Context, output io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fd, err := unix.Open(helperMount, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return errs.Wrap(errs.KindRequestUnavailable, err)
	}
	defer unix.Close(fd)
	var stat unix.Statfs_t
	if err := unix.Fstatfs(fd, &stat); err != nil {
		return errs.Wrap(errs.KindRequestUnavailable, err)
	}
	unit := uint64(stat.Frsize)
	if stat.Frsize <= 0 {
		if stat.Bsize <= 0 {
			return errs.New(errs.KindRequestUnavailable, "root filesystem block size is unavailable")
		}
		unit = uint64(stat.Bsize)
	}
	if stat.Blocks > math.MaxUint64/unit || stat.Bfree > stat.Blocks || stat.Bavail > stat.Bfree {
		return errs.New(errs.KindRequestUnavailable, "root filesystem capacity is unavailable")
	}
	usage := contract.Usage{Size: stat.Blocks * unit, Used: (stat.Blocks - stat.Bfree) * unit, Free: stat.Bavail * unit}
	if !usage.Valid() {
		return errs.New(errs.KindRequestUnavailable, "root filesystem capacity is unavailable")
	}
	return json.NewEncoder(output).Encode(usage)
}
