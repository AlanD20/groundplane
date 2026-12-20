package composehelper

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
)

type DirectPostgresRollbackRetirementInput struct {
	Inspection PostgresRollbackInspectionInput
	Attempt    workexecution.Attempt
	Progress   backingchange.RollbackCutover
	Serving    executionplan.PostgresRollbackServingReport
	Receipt    executionplan.PostgresRollbackServingReceipt
}

// RetireDirectPostgresRollbackCandidate removes the exact discarded container
// after the restored original's serving and restart policy proofs are committed.
// The caller authenticates the receipts and holds the rollback lifecycle claim.
func RetireDirectPostgresRollbackCandidate(ctx context.Context, input DirectPostgresRollbackRetirementInput) (
	resultErr error,
) {
	restore, attempt, progress, serving, receipt := input.Inspection, input.Attempt, input.Progress, input.Serving, input.Receipt
	if ctx == nil || attempt.StartedAt == nil || attempt.Executor.HostID != restore.HostID ||
		attempt.Input != progress.Plan ||
		progress.Pending != nil ||
		len(progress.Receipts) != 5 ||
		progress.Validate(restore.Rollback) != nil ||
		progress.Receipts[3].Proof != receipt.EndpointProof ||
		progress.Receipts[4].Proof != receipt.ServingProof ||
		restore.Rollback.CandidateMayHaveWritten && !restore.Rollback.Request.DiscardCandidateWrites {
		return invalidPostgresRollbackCandidateRetirement()
	}
	report, err := executionplan.EncodePostgresRollbackServingReport(attempt, serving)
	if err != nil {
		return err
	}
	if _, err := executionplan.EncodePostgresRollbackServingAck(report, receipt); err != nil {
		return err
	}
	prior, err := validateDirectPostgresRollbackInspection(restore)
	if err != nil {
		return err
	}
	candidate, accepted, err := openStoppedPostgresRollbackCandidate(restore, prior)
	if err != nil {
		return err
	}
	network, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil || network != serving.NetworkName ||
		serving.StableAlias != backingendpoint.New(prior.Target.ServiceID) ||
		serving.Original.ContainerID != prior.Target.ContainerID ||
		serving.Original.LocalImageID != prior.Target.ImageID ||
		serving.Original.ArtifactSHA256 != prior.AppliedArtifactSHA256 ||
		serving.Original.NetworkID != accepted.NetworkID ||
		serving.Original.EndpointID == accepted.EndpointID ||
		serving.Original.Storage != backingchange.PostgresStorageIdentity(restore.Original.Data) ||
		serving.Candidate.ContainerID != candidate.ContainerID ||
		!serving.Candidate.StartedAt.Equal(candidate.StartedAt) ||
		serving.Candidate.Storage != (backingchange.PostgresStorageIdentity{
			Device: restore.Restore.Adopted.DataDevice, Inode: restore.Restore.Adopted.DataInode,
		}) {
		return invalidPostgresRollbackCandidateRetirement()
	}
	ctx, expire := context.WithDeadline(ctx, attempt.Deadline)
	defer expire()
	ctx, limit := context.WithTimeout(ctx, 30*time.Second)
	defer limit()
	root := restore.Restore.VolumeRoot
	engine, err := backingfence.New(root)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, engine.Close()) }()
	readServing := func() error {
		active, err := engine.InspectPostgresRollbackRestoredRestartPolicy(
			ctx,
			prior.Target,
			prior.ConsumerNetworkID,
			serving.Original.NetworkID,
			*attempt.StartedAt,
			restore.Original.StoppedAt,
		)
		if err != nil || active.NetworkID != serving.Original.NetworkID ||
			active.EndpointID != serving.Original.EndpointID ||
			active.Address.String() != serving.Original.Address ||
			!active.StartedAt.Equal(serving.Original.StartedAt) {
			return errs.WrapJoined(errs.KindStateConflict, invalidPostgresRollbackCandidateRetirement(), err)
		}
		return verifyPostgresRollbackRetirementStorage(ctx, root, prior.Target, serving.Original.Storage)
	}
	if err := readServing(); err != nil {
		return err
	}
	actual, err := engine.Inspect(ctx, candidate)
	if err != nil {
		return err
	}
	if err := verifyPostgresRollbackRetirementStorage(ctx, root, candidate, serving.Candidate.Storage); err != nil {
		return err
	}
	if actual.Status == backingfence.Absent {
		return nil
	}
	if err := engine.RequirePostgresRollbackMembers(ctx, prior.Target, candidate); err != nil {
		return err
	}
	actual, err = engine.InspectPostgresRollbackCandidate(ctx, candidate, accepted, prior.ConsumerNetworkID, true)
	if err != nil ||
		!samePostgresRollbackObservation(actual, managedPostgresRollbackFenceObservation(serving.Candidate)) {
		return errs.WrapJoined(errs.KindStateConflict, invalidPostgresRollbackCandidateRetirement(), err)
	}
	if err := removeFencedPostgresRollbackContainer(ctx, engine, candidate); err != nil {
		return err
	}
	return readServing()
}

func verifyPostgresRollbackRetirementStorage(ctx context.Context, root string, target backingchange.FenceTarget,
	expected backingchange.PostgresStorageIdentity,
) error {
	storage, err := InspectPostgresRetainedData(ctx, root, target)
	if err != nil || backingchange.PostgresStorageIdentity(storage) != expected {
		return errs.WrapJoined(errs.KindStateConflict, invalidPostgresRollbackCandidateRetirement(), err)
	}
	return nil
}

func removeFencedPostgresRollbackContainer(
	ctx context.Context,
	engine *backingfence.Executor,
	target backingchange.FenceTarget,
) (resultErr error) {
	docker, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer func() { resultErr = errors.Join(resultErr, docker.Close()) }()
	// No force and no Volume removal. Reconcile a lost acknowledgement
	// against this full Docker ID while rollback still owns the claim.
	_, removeErr := docker.ContainerRemove(ctx, target.ContainerID, client.ContainerRemoveOptions{})
	actual, err := engine.Inspect(ctx, target)
	if err != nil || actual.Status != backingfence.Absent {
		return errs.WrapJoined(errs.KindStateConflict, invalidPostgresRollbackCandidateRetirement(), removeErr, err)
	}
	return nil
}

func invalidPostgresRollbackCandidateRetirement() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL rollback requires its exact fenced replacement and restored serving runtime",
	)
}
