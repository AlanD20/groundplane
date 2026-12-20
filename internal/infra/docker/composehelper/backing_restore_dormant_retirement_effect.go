package composehelper

import "context"

type dormantPostgresRetirementEffects struct {
	inspect         func(context.Context) (dormantPostgresRetirementState, error)
	verify          func(context.Context) error
	removeContainer func(context.Context) error
	removeVolume    func(context.Context) error
	removeDirectory func(context.Context) (bool, error)
}

func retireDormantPostgresRestore(ctx context.Context, docker dormantPostgresRetirementEffects) error {
	state, err := readDormantPostgresRetirementState(ctx, docker.inspect)
	if err != nil {
		return err
	}
	if state.Container {
		if err := docker.verify(ctx); err != nil {
			return err
		}
		// A lost Docker response is resolved by the following independent
		// readback. A non-force remove refuses to stop any live container.
		_ = docker.removeContainer(ctx)
		state, err = readDormantPostgresRetirementState(ctx, docker.inspect)
		if err != nil {
			return err
		}
		if state.Container {
			return invalidDormantPostgresRetirement()
		}
	}
	if state.Volume {
		_ = docker.removeVolume(ctx)
		state, err = readDormantPostgresRetirementState(ctx, docker.inspect)
		if err != nil {
			return err
		}
		if state.Container || state.Volume {
			return invalidDormantPostgresRetirement()
		}
	}
	for state.Directory {
		complete, err := docker.removeDirectory(ctx)
		if err != nil {
			return err
		}
		state, err = readDormantPostgresRetirementState(ctx, docker.inspect)
		if err != nil {
			return err
		}
		if state.Container || state.Volume || complete && state.Directory {
			return invalidDormantPostgresRetirement()
		}
	}
	return ctx.Err()
}

func readDormantPostgresRetirementState(ctx context.Context,
	read func(context.Context) (dormantPostgresRetirementState, error),
) (dormantPostgresRetirementState, error) {
	state, err := read(ctx)
	if err != nil {
		return state, err
	}
	if state.Container && !state.Volume || state.Volume && !state.Directory {
		return state, invalidDormantPostgresRetirement()
	}
	return state, nil
}
