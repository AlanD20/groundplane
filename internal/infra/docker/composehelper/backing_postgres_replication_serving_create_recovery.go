package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

type PostgresReplicationServingCreateRecoveryInput struct {
	Promotion       PostgresReplicationPrivatePromotionRecoveryInput
	Storage         PostgresReplicationStandbyStorage
	StandbyCreate   backingchange.PostgresReplicationStandbyCreateGrant
	TLS             backingchange.PostgresReplicationTLSProof
	TransferGrant   backingchange.PostgresReplicationStorageTransferGrant
	Transferred     backingchange.PostgresReplicationStorageTransferObservation
	StorageRevision int64
	RuntimeInput    []byte
	Managed         *backingchange.ManagedEndpointAuthority
	ManagedInput    workexecution.Input
}

// ConfirmInterruptedPostgresReplicationServingCreateReady proves empty
// runtime custody and the adopted volume before the first Create grant.
func ConfirmInterruptedPostgresReplicationServingCreateReady(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput,
) error {
	if ctx == nil || commands == nil {
		return invalidReplicationProbe()
	}
	commands = postgresRollbackAgentRunner{Runner: commands}
	return withInterruptedPostgresServingCreate(ctx, commands, input,
		func(ctx context.Context, spec dormantPostgresSpec, attest func(context.Context, string) error) error {
			if err := attest(ctx, ""); err != nil {
				return err
			}
			ids, err := listDormantPostgresContainers(ctx, commands, spec)
			if err != nil || len(ids) != 0 {
				return invalidReplicationProbe()
			}
			return ctx.Err()
		})
}

// CreateInterruptedPostgresReplicationServingCandidate may create the exact
// reviewed volume and dormant container under the first fresh grant. An
// expired inherited grant can only observe a complete previous Create.
func CreateInterruptedPostgresReplicationServingCandidate(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, grant executionplan.PostgresReplicationServingCreateGrant,
) (executionplan.PostgresReplicationServingCreated, error) {
	var observation executionplan.PostgresReplicationServingCreated
	fence := input.Promotion.Fence.Fence
	attempt := fence.Probe.Standby.Scope.Attempt
	transfer, err := input.Transferred.Reference(input.TransferGrant)
	now := time.Now()
	if commands == nil || err != nil || grant.Validate() != nil || grant.Effect != input.Promotion.Intent.Effect ||
		grant.StorageEvidence != transfer || grant.StorageRevision != input.StorageRevision ||
		grant.AdmittedAt.Before(input.Transferred.ObservedAt) || grant.AdmittedAt.After(now) ||
		grant.Replay && now.Before(grant.ExpiresAt) ||
		!grant.Replay && (grant.AdmittedAt.Before(attempt.Deadline) || !now.Before(grant.ExpiresAt)) {
		return observation, invalidReplicationProbe()
	}
	commands = postgresRollbackAgentRunner{Runner: commands}
	err = withInterruptedPostgresServingCreate(ctx, commands, input,
		func(ctx context.Context, spec dormantPostgresSpec, attest func(context.Context, string) error) error {
			hash, err := dormantPostgresConfigHash(ctx, commands, spec)
			if err != nil {
				return err
			}
			effects := interruptedPostgresServingCreateEffects{
				list:   func(ctx context.Context) ([]string, error) { return listDormantPostgresContainers(ctx, commands, spec) },
				attest: attest,
				create: func(ctx context.Context) ([]string, error) {
					if err := fence.ConfirmClaim(ctx, attempt); err != nil {
						return nil, err
					}
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					return createDormantPostgresRestore(ctx, commands, spec, hash)
				},
				inspect: func(ctx context.Context, id string) (time.Time, error) {
					return inspectPostgresReplicationServingCreated(
						ctx,
						commands,
						input.Managed,
						spec,
						id,
						fence.Intent.Binding.Serving.NetworkID,
						hash,
					)
				},
			}
			id, created, err := recoverPostgresServingCreate(ctx, grant, effects)
			if err != nil {
				return err
			}
			candidate := executionplan.DormantBackingCandidate{
				Input:          input.Promotion.Intent.Standby.CandidateInput,
				ArtifactID:     spec.artifact.GetArtifactId(),
				ContainerID:    id,
				LocalImageID:   spec.image,
				ConfigSHA256:   hash,
				DataVolumeID:   input.Transferred.VolumeID,
				DataDockerName: spec.data.GetDockerName(),
				DataDevice:     input.Transferred.Data.Device,
				DataInode:      input.Transferred.Data.Inode,
			}
			observation = executionplan.PostgresReplicationServingCreated{
				GrantRevision:   grant.Revision,
				StorageEvidence: transfer,
				Candidate:       candidate,
				CreatedAt:       created,
				ObservedAt:      time.Now().UTC(),
			}
			return observation.Validate(grant, input.Transferred, input.Promotion.Intent.Standby)
		})
	if err != nil {
		return executionplan.PostgresReplicationServingCreated{}, err
	}
	return observation, nil
}

func withInterruptedPostgresServingCreate(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput,
	run func(context.Context, dormantPostgresSpec, func(context.Context, string) error) error,
) error {
	return withInterruptedPostgresServingRuntime(
		ctx,
		commands,
		input,
		func(ctx context.Context, _ postgresReplicationPair, spec dormantPostgresSpec, attest func(context.Context, string, string) error) error {
			return run(ctx, spec, func(ctx context.Context, id string) error { return attest(ctx, id, "created") })
		},
	)
}

func withInterruptedPostgresServingRuntime(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput,
	run func(context.Context, postgresReplicationPair, dormantPostgresSpec, func(context.Context, string, string) error) error,
) error {
	promotion, grant := input.Promotion, input.TransferGrant
	fence := promotion.Fence.Fence
	if ctx == nil || input.Storage.SeedExecutor == nil || !grant.Replay || input.Transferred.Validate(grant) != nil ||
		grant.Revision >= input.StorageRevision || grant.ShutdownGrant.Promotion.Intent != promotion.Intent {
		return invalidReplicationProbe()
	}
	return withInterruptedPostgresStorageTransfer(
		ctx,
		commands,
		promotion,
		input.Storage,
		input.StandbyCreate,
		input.TLS,
		grant.ShutdownGrant,
		grant.Shutdown,
		func(ctx context.Context, pair postgresReplicationPair, target pginstancebackup.RestoreCandidateVolumeTarget,
			confirm confirmInterruptedPostgresTransferState,
		) error {
			private := PostgresReplicationPrivatePromotion{
				Fence:           fence,
				Isolation:       promotion.Fence.Isolation,
				Intent:          promotion.Intent,
				Cutoff:          promotion.Cutoff,
				ConfirmPromoted: promotion.ConfirmPromoted,
			}
			spec, files, err := openPostgresReplicationServingRuntime(PostgresReplicationServingCreateInput{
				Private:      private,
				Transferred:  input.Transferred,
				RuntimeInput: input.RuntimeInput,
				Managed:      input.Managed,
				ManagedInput: input.ManagedInput,
			}, pair, target)
			if err != nil {
				return err
			}
			return run(ctx, pair, spec, func(ctx context.Context, id, state string) error {
				if state != "created" && (state != "running" || id == "") {
					return invalidReplicationProbe()
				}
				read := func() error {
					return input.Storage.SeedExecutor.ConfirmInterruptedPromotedReplicationSeedTransfer(
						ctx,
						input.Storage.SeedRequest,
						input.Storage.SeedStage,
						fence.Probe.Standby.Seed,
						target,
						grant,
						input.Transferred,
						id != "",
					)
				}
				if err := read(); err != nil {
					return err
				}
				if err := attestPostgresReplicationServingConfiguration(
					ctx,
					commands,
					fence.Intent.Binding.Serving.NetworkID,
					target,
					spec,
					files,
				); err != nil {
					return err
				}
				if err := confirm(
					ctx,
					pginstancebackup.RestoreCandidateTransferAdopted,
					id,
					state == "created",
				); err != nil {
					return err
				}
				if err := confirmPostgresReplicationVolumeConsumers(
					ctx,
					commands,
					spec.data.GetDockerName(),
					"",
					id,
					state,
				); err != nil {
					return err
				}
				return read()
			})
		},
	)
}

type interruptedPostgresServingCreateEffects struct {
	list    func(context.Context) ([]string, error)
	attest  func(context.Context, string) error
	create  func(context.Context) ([]string, error)
	inspect func(context.Context, string) (time.Time, error)
}

func recoverPostgresServingCreate(ctx context.Context, grant executionplan.PostgresReplicationServingCreateGrant,
	effects interruptedPostgresServingCreateEffects,
) (string, time.Time, error) {
	ids, err := effects.list(ctx)
	if err != nil {
		return "", time.Time{}, err
	}
	if !grant.Replay {
		if len(ids) != 0 {
			return "", time.Time{}, invalidReplicationProbe()
		}
		launch, expire := context.WithDeadline(ctx, grant.ExpiresAt)
		defer expire()
		if err := effects.attest(launch, ""); err != nil {
			return "", time.Time{}, err
		}
		if latest, err := effects.list(launch); err != nil || len(latest) != 0 {
			return "", time.Time{}, invalidReplicationProbe()
		}
		if err := launch.Err(); err != nil {
			return "", time.Time{}, err
		}
		ids, err = effects.create(launch)
		if err != nil {
			return "", time.Time{}, err
		}
	}
	if len(ids) != 1 {
		return "", time.Time{}, invalidReplicationProbe()
	}
	id := ids[0]
	created, err := effects.inspect(ctx, id)
	if err != nil {
		return "", time.Time{}, err
	}
	if err := effects.attest(ctx, id); err != nil {
		return "", time.Time{}, err
	}
	latest, err := effects.inspect(ctx, id)
	if err != nil || latest != created || ctx.Err() != nil {
		return "", time.Time{}, invalidReplicationProbe()
	}
	ids, err = effects.list(ctx)
	if err != nil || len(ids) != 1 || ids[0] != id || ctx.Err() != nil {
		return "", time.Time{}, invalidReplicationProbe()
	}
	return id, created, nil
}
