package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"path/filepath"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ConfirmInterruptedPostgresStorageTransferReady proves the private source's
// clean shutdown and exact target vacancy without publishing storage.
func ConfirmInterruptedPostgresStorageTransferReady(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput,
	storage PostgresReplicationStandbyStorage,
	create backingchange.PostgresReplicationStandbyCreateGrant,
	tls backingchange.PostgresReplicationTLSProof,
	shutdownGrant backingchange.PostgresReplicationPrivateShutdownGrant,
	shutdown backingchange.PostgresReplicationPrivateShutdownObservation,
) error {
	return withInterruptedPostgresStorageTransfer(
		ctx,
		commands,
		input,
		storage,
		create,
		tls,
		shutdownGrant,
		shutdown,
		func(ctx context.Context, _ postgresReplicationPair, target pginstancebackup.RestoreCandidateVolumeTarget, confirm confirmInterruptedPostgresTransferState) error {
			probe := input.Fence.Fence.Probe
			read := func() error {
				return storage.SeedExecutor.ConfirmInterruptedPromotedReplicationSeedTransferSource(
					ctx,
					storage.SeedRequest,
					storage.SeedStage,
					probe.Standby.Seed,
					target,
					probe.Verified,
				)
			}
			if err := read(); err != nil {
				return err
			}
			if err := confirm(ctx, pginstancebackup.RestoreCandidateTransferPrivate, "", true); err != nil {
				return err
			}
			return read()
		},
	)
}

// TransferInterruptedPostgresPrivateStandbyStorage publishes the single clean
// data inode under a fresh grant. An expired inherited grant only verifies
// an inode which has already moved to its exact destination.
func TransferInterruptedPostgresPrivateStandbyStorage(ctx context.Context, commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput, storage PostgresReplicationStandbyStorage,
	create backingchange.PostgresReplicationStandbyCreateGrant, tls backingchange.PostgresReplicationTLSProof,
	grant backingchange.PostgresReplicationStorageTransferGrant,
) (backingchange.PostgresReplicationStorageTransferObservation, error) {
	var observation backingchange.PostgresReplicationStorageTransferObservation
	if grant.Validate() != nil {
		return observation, invalidReplicationProbe()
	}
	err := withInterruptedPostgresStorageTransfer(
		ctx,
		commands,
		input,
		storage,
		create,
		tls,
		grant.ShutdownGrant,
		grant.Shutdown,
		func(ctx context.Context, _ postgresReplicationPair, target pginstancebackup.RestoreCandidateVolumeTarget, confirm confirmInterruptedPostgresTransferState) error {
			var err error
			standby := input.Fence.Fence.Probe.Standby
			observation, err = storage.SeedExecutor.TransferInterruptedPromotedReplicationSeed(
				ctx,
				storage.SeedRequest,
				storage.SeedStage,
				standby.Seed,
				target,
				grant,
				func(ctx context.Context, state pginstancebackup.RestoreCandidateTransferState) error {
					return confirm(ctx, state, "", true)
				},
			)
			return err
		},
	)
	if err != nil {
		return backingchange.PostgresReplicationStorageTransferObservation{}, err
	}
	return observation, nil
}

type confirmInterruptedPostgresTransferState func(context.Context, pginstancebackup.RestoreCandidateTransferState, string, bool) error

func withInterruptedPostgresStorageTransfer(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput,
	storage PostgresReplicationStandbyStorage,
	create backingchange.PostgresReplicationStandbyCreateGrant,
	tls backingchange.PostgresReplicationTLSProof,
	shutdownGrant backingchange.PostgresReplicationPrivateShutdownGrant,
	shutdown backingchange.PostgresReplicationPrivateShutdownObservation,
	run func(context.Context, postgresReplicationPair, pginstancebackup.RestoreCandidateVolumeTarget, confirmInterruptedPostgresTransferState) error,
) (resultErr error) {
	history, fence := input.Fence, input.Fence.Fence
	standby, verified := fence.Probe.Standby, fence.Probe.Verified
	attempt := standby.Scope.Attempt
	ordinary := PostgresReplicationPrivatePromotion{Fence: fence, Isolation: history.Isolation,
		Intent: input.Intent, Cutoff: input.Cutoff, ConfirmPromoted: input.ConfirmPromoted}
	pair, err := ordinary.open()
	if ctx == nil || commands == nil || storage.SeedExecutor == nil || err != nil || fence.ConfirmClaim == nil ||
		!validInterruptedPostgresPrivatePromotionHistory(input, attempt, history.Actor) ||
		!shutdownGrant.Replay || shutdown.Validate(shutdownGrant) != nil || shutdownGrant.Promotion.Intent != input.Intent ||
		tls.Validate() != nil || !create.Replay || create.Revision != verified.Created.GrantRevision ||
		create.Preflight.Placement != verified.Created.Placement || !validPostgresReplicationCreateGrant(standby, create) {
		return invalidReplicationProbe()
	}
	replay, err := interruptedPostgresPrivatePromotionReplayFloor(input, pair, attempt.Deadline)
	if err != nil || !postgresPromotionCoversReplay(shutdownGrant.Promotion, replay) {
		return invalidReplicationProbe()
	}
	target, err := postgresReplicationServingVolume(standby.Scope.VolumeRoot, pair)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	stopped, err := inspectPrivatePostgresStandby(ctx, commands, standby)
	if err != nil || !stopped.cleanlyExited() || !stopped.CreatedAt.Equal(verified.Created.CreatedAt) ||
		!stopped.StartedAt.Equal(shutdown.StartedAt) || !stopped.FinishedAt.Equal(shutdown.FinishedAt) {
		return invalidReplicationProbe()
	}
	executor, err := backingfence.New(target.VolumeRoot)
	if err != nil {
		return err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	attest := interruptedPostgresPrivateTransferAttestation(
		commands,
		input,
		storage,
		create,
		tls,
		pair,
		executor,
		target,
		stopped,
	)
	return run(
		ctx,
		pair,
		target,
		func(ctx context.Context, state pginstancebackup.RestoreCandidateTransferState, candidate string, checkControl bool) error {
			if err := attest(ctx, state, candidate, checkControl); err != nil {
				return err
			}
			if !checkControl {
				return nil
			}
			checkpoint, control, err := readInterruptedPostgresTransferControl(ctx, commands, standby, target, state)
			if err != nil || checkpoint != shutdown.Checkpoint || control != shutdown.ControlSHA256 {
				return invalidReplicationProbe()
			}
			return attest(ctx, state, candidate, checkControl)
		},
	)
}

func interruptedPostgresPrivateTransferAttestation(
	commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput,
	storage PostgresReplicationStandbyStorage,
	create backingchange.PostgresReplicationStandbyCreateGrant,
	tls backingchange.PostgresReplicationTLSProof,
	pair postgresReplicationPair,
	executor *backingfence.Executor,
	target pginstancebackup.RestoreCandidateVolumeTarget,
	stopped privatePostgresStandbyInspection,
) confirmInterruptedPostgresTransferState {
	fence := input.Fence.Fence
	standby := fence.Probe.Standby
	volumeStandby := standby
	volumeStandby.ProtectedAccess = create.Preflight.SourceReceiptEvidence
	volumeStandby.ProtectedAccessRevision = create.Preflight.SourceReceiptRevision
	custody := PostgresReplicationStandbyInterruptionInput{
		Bridge: PostgresReplicationPrivateBridge{Standby: volumeStandby}, Storage: storage, TLS: tls, Create: create,
	}
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	floor := input.Intent.Source
	return func(ctx context.Context, state pginstancebackup.RestoreCandidateTransferState, candidate string, checkControl bool) error {
		if state != pginstancebackup.RestoreCandidateTransferPrivate &&
			state != pginstancebackup.RestoreCandidateTransferAdopted {
			return invalidReplicationProbe()
		}
		if !checkControl && (state != pginstancebackup.RestoreCandidateTransferAdopted || candidate == "") {
			return invalidReplicationProbe()
		}
		if err := fence.ConfirmClaim(ctx, standby.Scope.Attempt); err != nil {
			return err
		}
		latest, err := inspectPrivatePostgresStandby(ctx, commands, standby)
		if err != nil || latest != stopped {
			return invalidReplicationProbe()
		}
		adopted := state == pginstancebackup.RestoreCandidateTransferAdopted
		access, err := checkInterruptedPostgresPrivateMountCustody(ctx, commands, custody, latest, true, adopted)
		if err != nil || !access {
			return invalidReplicationProbe()
		}
		if err := confirmInterruptedPostgresTransferNoConsumers(ctx, commands, input, target, stopped, candidate); err != nil {
			return err
		}
		if err := fence.inspectState(ctx, commands, pair, executor, postgresWriterPrivateRestartDisabled, &stopped); err != nil {
			return err
		}
		observed, err := inspectInterruptedPromotionOriginal(
			ctx,
			commands,
			input,
			pair.Source.Target.ContainerID,
			query,
			floor,
		)
		if err != nil {
			return err
		}
		floor = observed
		return fence.ConfirmClaim(ctx, standby.Scope.Attempt)
	}
}

func confirmInterruptedPostgresTransferNoConsumers(ctx context.Context, commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput, target pginstancebackup.RestoreCandidateVolumeTarget,
	stopped privatePostgresStandbyInspection, candidate string,
) error {
	standby := input.Fence.Fence.Probe.Standby
	if candidate != "" && (!validReplicationDockerID(candidate) || candidate == stopped.ContainerID ||
		candidate == standby.Scope.Source.Target.ContainerID || candidate == standby.Seed.Launch.HelperContainerID) {
		return invalidReplicationProbe()
	}
	stage := standby.Seed.Launch.StageVolume
	volume, found, failure, err := inspectManagedComposeVolume(ctx, commands, stage)
	if err != nil || !found || failure != nil || volume.Name != stage {
		return invalidReplicationProbe()
	}
	stagePath := volume.Options["device"]
	if !filepath.IsAbs(stagePath) ||
		!strings.HasPrefix(filepath.Clean(stagePath), target.AuthorizedVolumeDir+string(filepath.Separator)) {
		return invalidReplicationProbe()
	}
	observer, err := localPostgresRollbackObserver(input.Fence.Actor.AgentID, target.VolumeRoot)
	if err != nil {
		return err
	}
	return verifyPostgresDataMountCustody(ctx, commands, postgresDataMountCustody{
		observer: observer, actor: input.Fence.Actor, workID: standby.Scope.Attempt.WorkItemID,
		paths:       []string{stagePath, filepath.Join(target.AuthorizedVolumeDir, target.CandidateComposeKey)},
		stageVolume: stage, stageUsers: [2]string{stopped.ContainerID, standby.Seed.Launch.HelperContainerID},
		candidateVolume: targetVolumeName(target), candidateUser: candidate,
	})
}

func readInterruptedPostgresTransferControl(
	ctx context.Context,
	commands runner.Runner,
	standby PostgresReplicationStandbyInput,
	target pginstancebackup.RestoreCandidateVolumeTarget,
	state pginstancebackup.RestoreCandidateTransferState,
) (postgres16protocol.ReplicationIdentity, [sha256.Size]byte, error) {
	if state == pginstancebackup.RestoreCandidateTransferPrivate {
		return readPrivatePostgresShutdownControl(ctx, commands, standby)
	}
	if state != pginstancebackup.RestoreCandidateTransferAdopted {
		return postgres16protocol.ReplicationIdentity{}, [sha256.Size]byte{}, invalidReplicationProbe()
	}
	var options strings.Builder
	mount := csv.NewWriter(&options)
	if err := mount.Write([]string{"type=bind", "source=" + filepath.Join(target.AuthorizedVolumeDir, target.CandidateComposeKey),
		"target=" + privateStandbyDataMount, "readonly", "bind-recursive=disabled"}); err != nil {
		return postgres16protocol.ReplicationIdentity{}, [sha256.Size]byte{}, err
	}
	mount.Flush()
	if err := mount.Error(); err != nil {
		return postgres16protocol.ReplicationIdentity{}, [sha256.Size]byte{}, err
	}
	return readPrivatePostgresControlDirectory(
		ctx,
		commands,
		standby.ImageID,
		strings.TrimSuffix(options.String(), "\n"),
		privateStandbyDataMount,
	)
}
