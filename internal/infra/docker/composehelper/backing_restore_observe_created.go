package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

// ObserveExistingDormantPostgresRestore discovers only a container already
// created by the reviewed Compose artifact. The exact-ID observer repeats
// ownership validation. No fallback reaches the prepare/create branch.
func ObserveExistingDormantPostgresRestore(
	ctx context.Context,
	taskRunner runner.Runner,
	input DormantPostgresRestoreInput,
) (DormantPostgresRestore, error) {
	commands, ids, err := observePostgresRestoreComposeMembers(ctx, taskRunner, input)
	if err != nil {
		return DormantPostgresRestore{}, err
	}
	if len(ids) != 1 {
		return DormantPostgresRestore{}, foreignDormantPostgresRestore()
	}
	return ObserveDormantPostgresRestore(ctx, commands, input, ids[0])
}

// RequireNoDormantPostgresRestore proves the candidate Compose scope is empty.
// The storage adapter must separately confirm no adoption path or bind exists.
func RequireNoDormantPostgresRestore(
	ctx context.Context,
	taskRunner runner.Runner,
	input DormantPostgresRestoreInput,
) error {
	_, ids, err := observePostgresRestoreComposeMembers(ctx, taskRunner, input)
	if err != nil {
		return err
	}
	if len(ids) != 0 {
		return foreignDormantPostgresRestore()
	}
	return nil
}

func observePostgresRestoreComposeMembers(
	ctx context.Context,
	taskRunner runner.Runner,
	input DormantPostgresRestoreInput,
) (runner.Runner, []string, error) {
	if ctx == nil || taskRunner == nil {
		return nil, nil, invalidDormantPostgresRestore()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return nil, nil, invalidDormantPostgresRestore()
	}
	spec, err := openDormantPostgresSpec(input)
	if err != nil {
		return nil, nil, err
	}
	commands := postgresRollbackAgentRunner{Runner: taskRunner}
	ids, err := listDormantPostgresContainers(ctx, commands, spec)
	if err != nil {
		return nil, nil, err
	}
	return commands, ids, nil
}
