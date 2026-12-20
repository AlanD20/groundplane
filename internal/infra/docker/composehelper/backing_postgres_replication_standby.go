package composehelper

import (
	"context"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

type PostgresReplicationStandbyInput struct {
	Scope                   PostgresReplicationSlotInput
	SlotReceipt             backingchange.PostgresReplicationSlotReceipt
	Seed                    pginstancebackup.ReplicationSeedResult
	SeedReceiptRevision     int64
	ContainerID             string
	ImageReference          string
	ImageID                 string
	Network                 string
	NetworkID               string
	SourceEndpointID        string
	SourceAddress           netip.Addr
	StandbyAddress          netip.Addr
	ProtectedAccess         workexecution.Input
	ProtectedAccessRevision int64
}

type PostgresReplicationStandbyLaunch = backingchange.PostgresReplicationStandbyLaunch

type PostgresReplicationStandbyAdmission struct {
	Launch     PostgresReplicationStandbyLaunch
	Revision   int64
	RecordedAt time.Time
	Replay     bool
}

type PostgresReplicationStandbyObserved = backingchange.PostgresReplicationStandbyObservation

// ConfirmPostgresStandbyPreparation reopens the authenticated seed receipt
// and protected file mount, along with the exact source's private network and
// host execution claim. A false started flag also requires the sealed seed
// manifest, inode, and absence of any earlier standby deployment.
type ConfirmPostgresStandbyPreparation func(context.Context, PostgresReplicationStandbyInput, bool) error

type RecordPostgresStandbyLaunch func(context.Context, PostgresReplicationStandbyLaunch) (PostgresReplicationStandbyAdmission, error)

// StartPreparedPostgresReplicationStandby starts a previously prepared exact
// container under a fresh durable admission and verifies its private replay.
func StartPreparedPostgresReplicationStandby(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationStandbyInput,
	confirm ConfirmPostgresStandbyPreparation,
	record RecordPostgresStandbyLaunch,
) (PostgresReplicationStandbyObserved, error) {
	if record == nil {
		return PostgresReplicationStandbyObserved{}, invalidReplicationProbe()
	}
	return runPostgresReplicationStandby(
		ctx,
		taskRunner,
		input,
		confirm,
		func(ctx context.Context, effects postgresStandbyEffects) (
			PostgresReplicationStandbyObserved, error,
		) {
			return startPostgresReplicationStandby(ctx, input, effects, record)
		},
	)
}

// ObservePreparedPostgresReplicationStandby reconciles the already recorded
// candidate. It only inspects the exact prior runtime and never reissues Start.
func ObservePreparedPostgresReplicationStandby(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationStandbyInput,
	confirm ConfirmPostgresStandbyPreparation,
	admission PostgresReplicationStandbyAdmission,
) (PostgresReplicationStandbyObserved, error) {
	if !admission.Replay || !validStandbyAdmission(input, admission) {
		return PostgresReplicationStandbyObserved{}, invalidReplicationProbe()
	}
	return runPostgresReplicationStandby(
		ctx,
		taskRunner,
		input,
		confirm,
		func(ctx context.Context, effects postgresStandbyEffects) (
			PostgresReplicationStandbyObserved, error,
		) {
			return finishPostgresReplicationStandby(ctx, admission, effects)
		},
	)
}

func runPostgresReplicationStandby(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationStandbyInput,
	confirm ConfirmPostgresStandbyPreparation,
	run func(context.Context, postgresStandbyEffects) (PostgresReplicationStandbyObserved, error),
) (PostgresReplicationStandbyObserved, error) {
	if ctx == nil || taskRunner == nil || confirm == nil || !input.valid() {
		return PostgresReplicationStandbyObserved{}, invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Scope.Attempt.Deadline)
	defer cancel()
	ctx, limit := context.WithTimeout(ctx, 30*time.Second)
	defer limit()
	return run(ctx, postgresStandbyEffects{
		inspect: func(ctx context.Context) (privatePostgresStandbyInspection, error) {
			return inspectPrivatePostgresStandby(ctx, taskRunner, input)
		},
		confirm: func(ctx context.Context, started bool) error { return confirm(ctx, input, started) },
		start: func(ctx context.Context) error {
			_, err := runEntryCommand(
				ctx,
				taskRunner,
				runner.RunCmdOpts{Name: DockerExecutable, Args: []string{"container", "start", input.ContainerID}},
			)
			return err
		},
		verify: func(ctx context.Context, observed privatePostgresStandbyInspection) (postgres16protocol.PhysicalReplay, error) {
			return verifyPrivatePostgresStandbyReplay(ctx, taskRunner, input, observed)
		},
	})
}

func (input PostgresReplicationStandbyInput) valid() bool {
	return input.validPreparation() && validReplicationDockerID(input.ContainerID) &&
		input.ContainerID != input.Scope.Source.Target.ContainerID && input.ContainerID != input.Seed.Launch.HelperContainerID &&
		input.ProtectedAccessRevision > input.SeedReceiptRevision
}

func (input PostgresReplicationStandbyInput) validPreparation() bool {
	return input.validSeedPlacement() && input.ProtectedAccessRevision > 0 && input.ProtectedAccess.Validate() == nil
}

func (input PostgresReplicationStandbyInput) validSeedPlacement() bool {
	intent, err := input.Scope.intent()
	network, networkErr := networkname.New(input.Network)
	seed, receipt := input.Seed, input.SlotReceipt
	if err != nil || networkErr != nil || network == "" || receipt.Intent != intent ||
		receipt.Source.Validate() != nil ||
		receipt.GrantRevision <= 0 ||
		seed.Launch.SlotReceiptRevision <= receipt.GrantRevision ||
		!usablePrivateStandbySlotReceipt(receipt) ||
		!validReplicationDockerID(input.NetworkID) ||
		!validReplicationDockerID(input.SourceEndpointID) ||
		input.SourceAddress == input.StandbyAddress ||
		!input.SourceAddress.Is4() ||
		!input.SourceAddress.IsGlobalUnicast() ||
		!input.StandbyAddress.Is4() ||
		!input.StandbyAddress.IsGlobalUnicast() ||
		!postgres16protocol.ValidDatabaseImage(input.ImageReference) ||
		!backingcatalog.ValidPinnedImage(input.ImageReference) ||
		!workloadimage.LocalIDValid(input.ImageID) ||
		input.SeedReceiptRevision <= seed.LaunchRevision ||
		seed.LaunchRevision <= seed.Launch.SlotReceiptRevision ||
		seed.Validate(input.Scope.Attempt.ID, backingchange.PostgresStorageIdentity(input.Scope.Source.Data)) != nil ||
		seed.Launch.CandidateInput != intent.Effect.CandidateInput ||
		seed.Launch.CandidateVolume != intent.Effect.Target.VolumeID ||
		seed.StartedAt.Before(receipt.ObservedAt) ||
		seed.ObservedAt.After(time.Now()) ||
		!seed.ObservedAt.Before(input.Scope.Attempt.Deadline) {
		return false
	}
	return true
}

func usablePrivateStandbySlotReceipt(receipt backingchange.PostgresReplicationSlotReceipt) bool {
	restart, err := postgres16protocol.ParseWALLSN(receipt.RestartLSN)
	flushed, flushErr := postgres16protocol.ParseWALLSN(receipt.Source.FlushLSN)
	return err == nil && flushErr == nil && restart <= flushed && !receipt.ObservedAt.IsZero() && receipt.Inactive &&
		receipt.SafeWALBytes > 0 && (receipt.WALStatus == "reserved" || receipt.WALStatus == "extended") &&
		receipt.WALKeepLimit > 0 && receipt.WALKeepLimit <= receipt.Intent.MaximumRetainedWALBytes
}
