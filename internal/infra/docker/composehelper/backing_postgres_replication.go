package composehelper

import (
	"context"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationRuntime struct {
	Generation backingchange.RuntimeGeneration
	Target     backingchange.FenceTarget
	Data       PostgresDataIdentity
	ConfigHash string
	EndpointID string
	Address    netip.Addr
}

type postgresReplicationPair struct {
	Plan        backingchange.Plan
	Cutover     backingchange.Cutover
	Network     string
	NetworkID   string
	Slot        string
	Source      PostgresReplicationRuntime
	SourceFloor postgres16protocol.ReplicationIdentity
	Candidate   PostgresReplicationRuntime
}

// PostgresReplicationCutoverProbe reopens the verified private standby.
// ConfirmFence must independently reopen the durable live writer fence.
type PostgresReplicationCutoverProbe struct {
	Cutover        backingchange.Cutover
	Standby        PostgresReplicationStandbyInput
	Verified       backingchange.PostgresReplicationVerifiedStandby
	ConfirmStandby func(context.Context, PostgresReplicationStandbyInput, backingchange.PostgresReplicationStandbyPlacement) error
	ConfirmFence   func(context.Context, PostgresReplicationRuntime, workexecution.Input) error
}

// CapturePostgresReplicationCutoff observes an already drained and fenced
// primary. It reads through the last inserted WAL position and requires that
// IDENTIFY_SYSTEM's flush position covers it through the ordinary WAL writer.
func CapturePostgresReplicationCutoff(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationCutoverProbe,
	inputID string,
	fence workexecution.Input,
) ([]byte, workexecution.Input, error) {
	return runPostgresReplicationProbe(ctx, taskRunner, input, backingchange.FenceOriginal, inputID, fence, nil)
}

// VerifyPostgresReplicationCutoff observes replay through the accepted
// cutoff while the source remains fenced and the candidate remains a standby.
func VerifyPostgresReplicationCutoff(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationCutoverProbe,
	inputID string,
	cutoff []byte,
) ([]byte, workexecution.Input, error) {
	if len(input.Cutover.Receipts) != 2 || len(cutoff) == 0 {
		return nil, workexecution.Input{}, invalidReplicationProbe()
	}
	return runPostgresReplicationProbe(
		ctx,
		taskRunner,
		input,
		backingchange.VerifyFinalData,
		inputID,
		input.Cutover.Receipts[1].Proof,
		cutoff,
	)
}

func runPostgresReplicationProbe(ctx context.Context, taskRunner runner.Runner, input PostgresReplicationCutoverProbe,
	step backingchange.Step, inputID string, fence workexecution.Input, cutoff []byte,
) (encoded []byte, reference workexecution.Input, resultErr error) {
	pair, err := input.open(step)
	if ctx == nil || taskRunner == nil || err != nil || input.ConfirmFence == nil || fence.Validate() != nil {
		return nil, workexecution.Input{}, invalidReplicationProbe()
	}
	ctx, deadline := context.WithDeadline(ctx, input.Standby.Scope.Attempt.Deadline)
	defer deadline()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	executor, err := backingfence.New(input.Standby.Scope.VolumeRoot)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			encoded, reference = nil, workexecution.Input{}
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	attest := func() error {
		if err := input.attest(ctx, taskRunner, pair, executor.Inspect); err != nil {
			return err
		}
		return input.ConfirmFence(ctx, pair.Source, fence)
	}
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, taskRunner, id, kind)
	}
	return readPostgresReplicationProof(ctx, pair, step, inputID, fence, cutoff, attest, query)
}

func readPostgresReplicationProof(ctx context.Context, input postgresReplicationPair, step backingchange.Step,
	inputID string, fence workexecution.Input, cutoff []byte, attest func() error, run postgresReplicationQueryRunner,
) ([]byte, workexecution.Input, error) {
	if err := attest(); err != nil {
		return nil, workexecution.Input{}, err
	}
	if err := confirmPostgresReplicationWriterCensus(ctx, input, run); err != nil {
		return nil, workexecution.Input{}, err
	}
	source, replay, err := observePostgresReplication(ctx, input, run, step)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	if err := confirmPostgresReplicationWriterCensus(ctx, input, run); err != nil {
		return nil, workexecution.Input{}, err
	}
	if err := attest(); err != nil {
		return nil, workexecution.Input{}, err
	}
	if step == backingchange.FenceOriginal {
		return backingchange.CapturePostgresReplicationCutoff(input.Plan, input.Cutover, inputID, fence, source)
	}
	return backingchange.VerifyPostgresReplicationReplay(input.Plan, input.Cutover, inputID, cutoff, replay)
}

func invalidReplicationProbe() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL replication probe differs from the sealed runtimes or durable WAL boundary",
	)
}
