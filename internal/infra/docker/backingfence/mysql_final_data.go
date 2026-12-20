package backingfence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type MySQLFinalDataInput struct {
	Fence             MySQLDirectFenceInput
	FenceReport       *agentpb.BackingChangeMySQLFenceReport
	FenceAck          *agentpb.BackingChangeMySQLFenceReceiptAck
	FenceGrantedAt    time.Time
	FinalDataGrant    backingchange.Effect
	FinalDataRevision int64
}

// VerifyMySQLFinalData checks the original fence's authenticated commit
// evidence under its subsequent native VerifyFinalData grant. The caller
// supplies the report, acknowledgement, and original grant time from the
// admitted Controller session and holds the Backing Service lifecycle lock.
func (executor *Executor) VerifyMySQLFinalData(ctx context.Context, input MySQLFinalDataInput,
	verifyConfiguration func(context.Context) error,
) (executionplan.MySQLFinalDataObservation, error) {
	var zero executionplan.MySQLFinalDataObservation
	if executor == nil || executor.docker == nil || ctx == nil || verifyConfiguration == nil {
		return zero, invalidMySQLFinalData()
	}
	now := time.Now()
	proof, err := openMySQLFinalDataFence(input, now)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, input.Fence.Attempt.Deadline)
	defer cancel()
	return executor.verifyMySQLFinalDataAt(ctx, input, proof, now, verifyConfiguration)
}

func (executor *Executor) verifyMySQLFinalDataAt(
	ctx context.Context,
	input MySQLFinalDataInput,
	proof executionplan.MySQLFenceObservation,
	historicalAt time.Time,
	verifyConfiguration func(context.Context) error,
) (_ executionplan.MySQLFinalDataObservation, resultErr error) {
	var zero executionplan.MySQLFinalDataObservation
	census, prior, err := executor.openMySQLFinalDataCensusAt(ctx, input.Fence, proof, historicalAt)
	if err != nil {
		return zero, err
	}
	storage, err := mysqlrestorecandidate.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := storage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	verifyDormant := func(ctx context.Context) error {
		if err := verifyConfiguration(ctx); err != nil {
			return err
		}
		return storage.VerifyCensusDormantStorage(ctx, input.Fence.Origin, input.Fence.Adopted, census.binding)
	}
	verifyTree := func(ctx context.Context) error {
		return storage.VerifyDormantTransferredStorage(ctx, input.Fence.Origin, input.Fence.Adopted, census.binding)
	}
	if err := executor.verifyMySQLFinalData(ctx, input, proof, census, prior, verifyDormant, verifyTree); err != nil {
		return zero, err
	}
	adopted := input.Fence.Adopted
	catalog, err := hex.DecodeString(input.Fence.Origin.ExpectedCatalogInventorySHA256)
	if err != nil || len(catalog) != sha256.Size {
		return zero, invalidMySQLFinalData()
	}
	observation := executionplan.MySQLFinalDataObservation{
		Candidate: input.Fence.Dormant, ConsumerDockerID: census.target.ConsumerNetwork.DockerID,
		Storage: backingchange.MySQLFenceStorage{
			Device:     adopted.Intent.Device,
			Inode:      adopted.Intent.Inode,
			ServerUUID: adopted.ServerUUID,
		},
		CatalogSHA256: [sha256.Size]byte(
			catalog,
		), TreeSHA256: adopted.TreeSHA256, Bytes: adopted.Bytes, Entries: adopted.Entries,
	}
	if err := observation.Validate(); err != nil {
		return zero, err
	}
	return observation, nil
}

func openMySQLFinalDataFence(
	input MySQLFinalDataInput,
	observedAt time.Time,
) (executionplan.MySQLFenceObservation, error) {
	if !observedAt.Before(input.Fence.Attempt.Deadline) {
		return executionplan.MySQLFenceObservation{}, invalidMySQLFinalData()
	}
	return openMySQLFinalDataFenceAt(input, observedAt)
}

func openMySQLFinalDataFenceAt(
	input MySQLFinalDataInput,
	observedAt time.Time,
) (executionplan.MySQLFenceObservation, error) {
	var zero executionplan.MySQLFenceObservation
	scope, err := executionplan.EncodeMySQLFenceCandidateRequest(
		input.Fence.Attempt,
		input.Fence.Grant,
		input.Fence.GrantRevision,
	)
	if err != nil || !proto.Equal(scope, input.FenceReport.GetScope()) || input.FenceGrantedAt.IsZero() ||
		input.Fence.Attempt.StartedAt == nil || input.FenceGrantedAt.Before(*input.Fence.Attempt.StartedAt) ||
		!input.FenceGrantedAt.Before(input.Fence.Attempt.Deadline) {
		return zero, invalidMySQLFinalData()
	}
	fence, err := executionplan.DecodeMySQLFenceReceiptAck(input.FenceAck, input.FenceReport)
	if err != nil || input.FinalDataRevision <= input.FenceAck.GetReceiptRevision() ||
		fence.Effect != input.Fence.Grant {
		return zero, invalidMySQLFinalData()
	}
	proof, err := executionplan.DecodeMySQLFenceReport(input.FenceReport)
	if err != nil || proof.ObservedAt.Before(input.FenceGrantedAt) || proof.ObservedAt.After(observedAt) {
		return zero, invalidMySQLFinalData()
	}
	progress := backingchange.Cutover{
		Plan:     input.Fence.Attempt.Input,
		Receipts: []backingchange.Receipt{input.Fence.Verified, fence},
	}
	progress, err = progress.Begin(input.Fence.Plan)
	if err != nil || progress.Pending == nil || *progress.Pending != input.FinalDataGrant ||
		input.FinalDataGrant.Sequence != 3 || input.FinalDataGrant.Step != backingchange.VerifyFinalData {
		return zero, invalidMySQLFinalData()
	}
	return proof, nil
}

func (executor *Executor) openMySQLFinalDataCensus(ctx context.Context, input MySQLDirectFenceInput,
	proof executionplan.MySQLFenceObservation,
) (mySQLFenceCensus, *backingchange.DirectPredecessor, error) {
	return executor.openMySQLFinalDataCensusAt(ctx, input, proof, time.Now())
}

func (executor *Executor) openMySQLFinalDataCensusAt(ctx context.Context, input MySQLDirectFenceInput,
	proof executionplan.MySQLFenceObservation, historicalAt time.Time,
) (mySQLFenceCensus, *backingchange.DirectPredecessor, error) {
	if proof.Absence != nil {
		census, err := openMySQLAbsenceCensus(executor.volumeRoot, input, historicalAt)
		return census, nil, err
	}
	prior, err := executionplan.OpenBackingInstancePredecessor(
		input.PriorInput,
		input.Plan,
		input.Attempt.Executor.HostID,
		executor.volumeRoot,
	)
	if err != nil {
		return mySQLFenceCensus{}, nil, err
	}
	present := proof.Present
	if prior.Target.Engine != MySQL || present == nil || present.ContainerID != prior.Target.ContainerID ||
		!present.StartedAt.Equal(prior.Target.StartedAt) || present.FinishedAt.After(proof.ObservedAt) ||
		present.Storage.ServerUUID == input.Adopted.ServerUUID ||
		present.Storage.Device == input.Adopted.Intent.Device && present.Storage.Inode == input.Adopted.Intent.Inode {
		return mySQLFenceCensus{}, nil, invalidMySQLFinalData()
	}
	target, err := executor.resolveMySQLPresentTarget(ctx, prior)
	if err != nil {
		return mySQLFenceCensus{}, nil, err
	}
	census, err := openMySQLFenceCensus(
		executor.volumeRoot,
		input,
		target,
		prior.AuthorizedVolumeDirectory,
		historicalAt,
	)
	return census, &prior, err
}

func (executor *Executor) verifyMySQLFinalData(
	ctx context.Context,
	input MySQLFinalDataInput,
	proof executionplan.MySQLFenceObservation,
	census mySQLFenceCensus,
	prior *backingchange.DirectPredecessor,
	verifyDormant, verifyTree func(context.Context) error,
) error {
	if err := verifyTree(ctx); err != nil {
		return err
	}
	if prior == nil {
		current, err := executor.proveBoundMySQLAbsence(ctx, census, verifyDormant)
		if err != nil {
			return err
		}
		if !sameMySQLFinalDataAbsence(current, proof.Absence) {
			return invalidMySQLFinalData()
		}
		return nil
	}
	present := proof.Present
	verifyFencedDormant := func(ctx context.Context) error {
		if err := verifyDormant(ctx); err != nil {
			return err
		}
		return executor.verifyMySQLFinalDataOriginal(ctx, *prior, *present, input.FenceGrantedAt)
	}
	return executor.verifyMySQLPresentOwnership(ctx, census, *prior, present.Storage, verifyFencedDormant)
}

func (executor *Executor) verifyMySQLFinalDataOriginal(ctx context.Context, prior backingchange.DirectPredecessor,
	proof backingchange.MySQLFencePresent, grantedAt time.Time,
) error {
	state, stored, err := executor.InspectMySQLOriginal(ctx, prior)
	if err != nil {
		return err
	}
	if state.ContainerID != proof.ContainerID || state.Status != Exited || !state.RestartDisabled ||
		state.ExitCode != 0 ||
		!state.StartedAt.Equal(proof.StartedAt) ||
		!state.FinishedAt.Equal(proof.FinishedAt) ||
		stored != proof.Storage {
		return invalidMySQLFinalData()
	}
	log, err := executor.readMySQLOriginalLog(ctx, prior.Target)
	if err != nil {
		return err
	}
	defer clear(log)
	digest, err := mySQLOriginalShutdownProof(log, proof.EngineLogPrefix, grantedAt, state)
	if err != nil || digest != proof.EngineShutdownSHA256 {
		return invalidMySQLFinalData()
	}
	return nil
}

func sameMySQLFinalDataAbsence(
	observed backingchange.MySQLFenceAbsence,
	expected *backingchange.MySQLFenceAbsence,
) bool {
	return expected != nil && observed.ProjectID == expected.ProjectID &&
		observed.EnvironmentID == expected.EnvironmentID &&
		observed.ServiceID == expected.ServiceID &&
		observed.PriorContainerID == expected.PriorContainerID &&
		observed.ConsumerNetworkID == expected.ConsumerNetworkID &&
		observed.ConsumerDockerID == expected.ConsumerDockerID &&
		observed.DormantCandidateID == expected.DormantCandidateID &&
		slices.Equal(observed.ObservedVolumeIDs, expected.ObservedVolumeIDs) &&
		slices.Equal(observed.CheckedConsumerIDs, expected.CheckedConsumerIDs) &&
		slices.Equal(observed.CheckedAttachIDs, expected.CheckedAttachIDs)
}

func invalidMySQLFinalData() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL final data requires the authenticated original fence, unchanged adopted data, and the exact dormant candidate",
	)
}
