//go:build !linux

package entrymaterializer

import (
	"context"
	"io"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
)

func Verify(ctx context.Context, source io.ReadCloser, limits entrymaterialization.Limits) error {
	return Run(ctx, source, limits)
}

func VerifyExistingGeneratedEnvironment(
	ctx context.Context,
	_, _ string,
	_ uint64,
	_ entrymaterialization.Digest,
) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	return internalError("linux openat2 support is required")
}
