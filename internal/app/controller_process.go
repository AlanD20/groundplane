package app

import (
	"context"

	"github.com/AlanD20/groundplane/internal/app/hostcommands"
)

// RunControllerProcess dispatches the ordinary daemon and the dedicated
// binary's closed bootstrap modes.
func RunControllerProcess(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return RunController(ctx)
	}
	return hostcommands.RunControllerRecovery(ctx, args)
}
