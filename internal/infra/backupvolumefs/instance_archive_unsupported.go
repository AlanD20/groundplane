//go:build !linux

package backupvolumefs

import (
	"context"
	"io"
	"os"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
)

type InstanceStage struct{}

func OpenInstanceStage(context.Context, *os.File, uint64, uint64, InstanceArchiveBounds) (*InstanceStage, error) {
	return nil, unsupported()
}

func (*InstanceStage) Close() error { return nil }

func (*InstanceStage) Capture(context.Context, io.Writer, backupobject.SourceFormat) (InstanceTarEvidence, error) {
	return InstanceTarEvidence{}, unsupported()
}

func (*InstanceStage) Materialize(context.Context, io.ReaderAt, backupobject.SourceFormat, InstanceTarEvidence) error {
	return unsupported()
}
