//go:build !linux

package instancestage

import (
	"context"
	"os"

	"github.com/AlanD20/groundplane/pkg/errs"
)

type stageRoot struct{}
type Stage struct{}

func unavailable() error {
	return errs.New(errs.KindStrategyNotImplemented, "database instance staging requires a Linux Agent")
}

func agentStageRoot() (stageRoot, error) { return stageRoot{}, unavailable() }

func (*Manager) Prepare(context.Context, Spec, uint64) (*Stage, error) {
	return nil, unavailable()
}

func (*Manager) Open(context.Context, Spec) (*Stage, error) {
	return nil, unavailable()
}

func (*Manager) Remove(context.Context, Spec) error { return unavailable() }

func (*Manager) Absent(context.Context, Spec) (bool, error) { return false, unavailable() }

func (*Manager) VolumePresent(context.Context, Spec) (bool, error) { return false, unavailable() }

func ValidateVolume(context.Context, Spec, Volume) error { return unavailable() }

func (*Stage) Close() error { return unavailable() }

func (*Stage) DuplicateDirectory() (*os.File, uint64, uint64, error) {
	return nil, 0, 0, unavailable()
}
