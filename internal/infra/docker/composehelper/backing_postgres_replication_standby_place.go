package composehelper

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

type AdmitPostgresReplicationStandbyCreate func(context.Context, backingchange.PostgresReplicationStandbyCreatePreflight) (
	backingchange.PostgresReplicationStandbyCreateGrant, error,
)

func CreatePreparedPostgresReplicationStandby(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivateBridge,
	preflight backingchange.PostgresReplicationStandbyCreatePreflight,
	storage PostgresReplicationStandbyStorage,
	confirmWork func(context.Context) error,
	admit AdmitPostgresReplicationStandbyCreate,
) (backingchange.PostgresReplicationStandbyCreatedObservation, error) {
	var zero backingchange.PostgresReplicationStandbyCreatedObservation
	if ctx == nil || commands == nil || confirmWork == nil || admit == nil ||
		!validPostgresReplicationStandbyPlacement(input, preflight) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Standby.Scope.Attempt.Deadline)
	defer cancel()
	effects := postgresReplicationStandbyCreateEffects{
		prepare: func(ctx context.Context) (runner.RunCmdOpts, error) {
			return preparePostgresReplicationDockerCreate(ctx, commands, input, preflight.Placement,
				func(ctx context.Context, placement backingchange.PostgresReplicationStandbyPlacement) error {
					if err := confirmWork(ctx); err != nil {
						return err
					}
					return storage.confirmBeforeAccessVolume(ctx, commands, input.Standby, placement)
				})
		},
		bind: func(ctx context.Context, grant backingchange.PostgresReplicationStandbyCreateGrant) error {
			if err := createPostgresReplicationAccessVolume(ctx, commands, input.Standby, storage.AccessStage, grant); err != nil {
				return err
			}
			return confirmPostgresReplicationCreatedStandbyAccess(
				ctx,
				commands,
				input.Standby,
				storage,
				grant,
				"",
				confirmWork,
			)
		},
		dispatch: func(ctx context.Context, cmd runner.RunCmdOpts) {
			// A Docker error response may arrive after the kernel created the
			// container. Independent physical readback is authoritative.
			out, _ := runEntryCommand(ctx, commands, cmd)
			clear(out.Stdout)
		},
		inspect: func(ctx context.Context) (privatePostgresStandbyInspection, error) {
			return inspectPrivatePostgresStandbyAt(
				ctx,
				commands,
				input.Standby,
				privatePostgresStandbyName(input.Standby),
			)
		},
		confirm: func(ctx context.Context, grant backingchange.PostgresReplicationStandbyCreateGrant, containerID string) error {
			return confirmPostgresReplicationCreatedStandbyAccess(
				ctx,
				commands,
				input.Standby,
				storage,
				grant,
				containerID,
				confirmWork,
			)
		},
	}
	return runPostgresReplicationStandbyCreate(ctx, input.Standby, preflight, effects, admit)
}

// ObservePreparedPostgresReplicationStandbyCreate verifies an already
// consumed grant. It cannot issue another Docker Create.
func ObservePreparedPostgresReplicationStandbyCreate(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivateBridge,
	grant backingchange.PostgresReplicationStandbyCreateGrant,
	storage PostgresReplicationStandbyStorage,
	confirmWork func(context.Context) error,
) (backingchange.PostgresReplicationStandbyCreatedObservation, error) {
	var zero backingchange.PostgresReplicationStandbyCreatedObservation
	if ctx == nil || commands == nil || confirmWork == nil || !grant.Replay ||
		!validPostgresReplicationStandbyPlacement(
			input,
			grant.Preflight,
		) || !validPostgresReplicationCreateGrant(input.Standby, grant) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Standby.Scope.Attempt.Deadline)
	defer cancel()
	return observePostgresReplicationStandbyCreate(
		ctx,
		grant,
		func(ctx context.Context) (privatePostgresStandbyInspection, error) {
			return inspectPrivatePostgresStandbyAt(
				ctx,
				commands,
				input.Standby,
				privatePostgresStandbyName(input.Standby),
			)
		},
		func(ctx context.Context, grant backingchange.PostgresReplicationStandbyCreateGrant, containerID string) error {
			return confirmPostgresReplicationCreatedStandbyAccess(
				ctx,
				commands,
				input.Standby,
				storage,
				grant,
				containerID,
				confirmWork,
			)
		},
	)
}

func confirmPostgresReplicationCreatedStandbyAccess(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInput,
	storage PostgresReplicationStandbyStorage,
	grant backingchange.PostgresReplicationStandbyCreateGrant,
	containerID string,
	confirmWork func(context.Context) error,
) error {
	if err := confirmWork(ctx); err != nil {
		return err
	}
	storage.CreateGrant = grant
	return storage.Confirm(ctx, commands, input, grant.Preflight.Placement, containerID, false)
}

type postgresReplicationStandbyCreateEffects struct {
	prepare  func(context.Context) (runner.RunCmdOpts, error)
	bind     func(context.Context, backingchange.PostgresReplicationStandbyCreateGrant) error
	dispatch func(context.Context, runner.RunCmdOpts)
	inspect  func(context.Context) (privatePostgresStandbyInspection, error)
	confirm  func(context.Context, backingchange.PostgresReplicationStandbyCreateGrant, string) error
}

func runPostgresReplicationStandbyCreate(ctx context.Context, input PostgresReplicationStandbyInput,
	preflight backingchange.PostgresReplicationStandbyCreatePreflight, effects postgresReplicationStandbyCreateEffects,
	admit AdmitPostgresReplicationStandbyCreate,
) (backingchange.PostgresReplicationStandbyCreatedObservation, error) {
	var zero backingchange.PostgresReplicationStandbyCreatedObservation
	if _, err := effects.prepare(ctx); err != nil {
		return zero, err
	}
	preflight.NameVacant, preflight.AccessVolumeVacant, preflight.ObservedAt = true, true, time.Now().UTC()
	grant, err := admit(ctx, preflight)
	if err != nil {
		return zero, err
	}
	if grant.Replay || grant.Preflight != preflight || !validPostgresReplicationCreateGrant(input, grant) {
		return zero, invalidReplicationProbe()
	}
	dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	command, err := effects.prepare(dispatch)
	if err != nil {
		return zero, err
	}
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	if err := effects.bind(dispatch, grant); err != nil {
		return zero, err
	}
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	effects.dispatch(dispatch, command)
	return observePostgresReplicationStandbyCreate(ctx, grant, effects.inspect, effects.confirm)
}

func observePostgresReplicationStandbyCreate(
	ctx context.Context,
	grant backingchange.PostgresReplicationStandbyCreateGrant,
	inspect func(context.Context) (privatePostgresStandbyInspection, error),
	confirm func(context.Context, backingchange.PostgresReplicationStandbyCreateGrant, string) error,
) (backingchange.PostgresReplicationStandbyCreatedObservation, error) {
	var zero backingchange.PostgresReplicationStandbyCreatedObservation
	current, err := inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !current.created() || !validReplicationDockerID(current.ContainerID) ||
		!current.CreatedAt.After(grant.AdmittedAt) ||
		!current.CreatedAt.Before(grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	if err := confirm(ctx, grant, current.ContainerID); err != nil {
		return zero, err
	}
	again, err := inspect(ctx)
	if err != nil || current != again || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return backingchange.PostgresReplicationStandbyCreatedObservation{
		Placement:     grant.Preflight.Placement,
		GrantRevision: grant.Revision,
		ContainerID:   current.ContainerID,
		CreatedAt:     current.CreatedAt,
		ObservedAt:    time.Now().UTC(),
		CreatedOnly:   true,
	}, nil
}

func validPostgresReplicationStandbyPlacement(
	input PostgresReplicationPrivateBridge,
	preflight backingchange.PostgresReplicationStandbyCreatePreflight,
) bool {
	standby, placement := input.Standby, preflight.Placement
	return input.valid() && standby.validPreparation() && placement.Validate(standby.Scope.Attempt.ID) == nil &&
		preflight.MaterialRevision > standby.SeedReceiptRevision &&
		preflight.MaterialEvidence.Validate() == nil && preflight.SourceReceiptRevision > preflight.MaterialRevision &&
		preflight.SourceReceiptRevision == standby.ProtectedAccessRevision && preflight.SourceReceiptEvidence == standby.ProtectedAccess &&
		placement.ImageReference == standby.ImageReference && placement.ImageID == standby.ImageID &&
		placement.NetworkID == standby.NetworkID && placement.Address == standby.StandbyAddress &&
		placement.StageVolume == standby.Seed.Launch.StageVolume && placement.StageStorage == standby.Seed.Launch.StageStorage &&
		placement.DataStorage == standby.Seed.Data && placement.ManifestSHA256 == standby.Seed.ManifestSHA256 &&
		placement.AccessVolume == privatePostgresStandbyAccessVolume(standby)
}

func validPostgresReplicationCreateGrant(
	input PostgresReplicationStandbyInput,
	grant backingchange.PostgresReplicationStandbyCreateGrant,
) bool {
	return grant.Preflight.NameVacant && grant.Preflight.AccessVolumeVacant &&
		grant.Revision > grant.Preflight.SourceReceiptRevision &&
		!grant.Preflight.ObservedAt.IsZero() &&
		!grant.AdmittedAt.Before(grant.Preflight.ObservedAt) &&
		!grant.AdmittedAt.After(time.Now()) &&
		grant.AdmittedAt.Before(grant.ExpiresAt) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationStandbyCreateWindow &&
		!grant.ExpiresAt.After(input.Scope.Attempt.Deadline)
}

func preparePostgresReplicationDockerCreate(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivateBridge,
	placement backingchange.PostgresReplicationStandbyPlacement,
	confirm func(context.Context, backingchange.PostgresReplicationStandbyPlacement) error,
) (runner.RunCmdOpts, error) {
	var zero runner.RunCmdOpts
	bridge, err := ObservePostgresReplicationPrivateBridge(ctx, commands, input)
	if err != nil {
		return zero, err
	}
	image, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 1024,
		Args: []string{"image", "inspect", "--format", "{{.Id}}", placement.ImageReference}})
	defer clear(image.Stdout)
	if err != nil || strings.TrimSuffix(string(image.Stdout), "\n") != placement.ImageID {
		return zero, invalidReplicationProbe()
	}
	if err := confirm(ctx, placement); err != nil {
		return zero, err
	}
	list, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 1024,
		Args: []string{
			"container",
			"ls",
			"--all",
			"--quiet",
			"--filter",
			"name=" + privatePostgresStandbyName(input.Standby),
		}})
	defer clear(list.Stdout)
	if err != nil || len(list.Stdout) != 0 {
		return zero, invalidReplicationProbe()
	}
	return PlanPostgresReplicationStandbyCreate(input.Standby, bridge)
}
