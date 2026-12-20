package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const mysqlFenceReceiptKind = "backing-change-mysql-fence-receipt"

type MySQLFenceReceiptRequest struct {
	GrantRevision int64                     `json:"grant_revision"`
	ObservedAt    time.Time                 `json:"observed_at"`
	Present       *change.MySQLFencePresent `json:"present,omitempty"`
	Absence       *change.MySQLFenceAbsence `json:"absence,omitempty"`
}

type PreparedMySQLFenceReceipt struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedMySQLFenceReceipt struct {
	Attempt          AttemptRef               `json:"attempt"`
	Request          MySQLFenceReceiptRequest `json:"request"`
	GrantedAt        time.Time                `json:"granted_at"`
	DisabledRevision int64                    `json:"disabled_revision,omitempty"`
	ShutdownRevision int64                    `json:"shutdown_revision,omitempty"`
	Recovery         string                   `json:"recovery,omitempty"`
}

func mysqlFenceReceiptKey(workID string) string { return StateKey(workID) + "/mysql-fence/verified" }

// PrepareMySQLFenceReceipt stages the engine-specific proof atomically with
// the native predecessor fence. Its caller owns session authentication.
func (repository *Repository) PrepareMySQLFenceReceipt(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLFenceReceiptRequest, at time.Time,
) (PreparedMySQLFenceReceipt, error) {
	var zero PreparedMySQLFenceReceipt
	if request.GrantRevision <= 0 || request.ObservedAt.IsZero() ||
		(request.Present == nil) == (request.Absence == nil) {
		return zero, conflict("MySQL predecessor fence requires exactly one clean shutdown or positive absence proof")
	}
	request.ObservedAt = request.ObservedAt.UTC()
	if request.Present != nil {
		present := *request.Present
		present.StartedAt, present.FinishedAt = present.StartedAt.UTC(), present.FinishedAt.UTC()
		request.Present = &present
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	receiptKey := mysqlFenceReceiptKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	cutover := loaded.state.Cutover
	if len(cutover.Receipts) >= 2 {
		replayed, err := repository.replayMySQLFenceReceipt(
			ctx,
			ref,
			revision,
			at,
			request,
			cutover.Receipts[1],
			values[0],
		)
		if err != nil {
			return zero, err
		}
		access, err := repository.readMySQLCommittedCandidateAccessFromSnapshot(ctx, ref, loaded, at)
		if err != nil {
			return zero, err
		}
		replayed.Change.Conditions, err = JoinPostgresCredentialReadConditions(
			replayed.Change.Conditions,
			access.Conditions,
		)
		if err != nil {
			return zero, err
		}
		return replayed, nil
	}
	checkpoint := loaded.view.Checkpoint.Record
	if values[0] != nil || checkpoint == nil || request.ObservedAt.Before(checkpoint.RecordedAt) ||
		request.ObservedAt.After(at) || !request.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, conflict("MySQL predecessor fence proof is stale or already holds a different observation")
	}
	authority, err := repository.loadMySQLFence(ctx, ref, revision, request.GrantRevision, at)
	if err != nil {
		return zero, err
	}
	var target change.FenceTarget
	if authority.prior.Runtime != nil {
		target = authority.prior.Runtime.Target
	}
	var storage change.MySQLFenceStorage
	if request.Present != nil {
		storage = request.Present.Storage
	}
	actions, err := repository.readMySQLFenceActions(ctx, ref, revision, request.GrantRevision, target, storage)
	if err != nil {
		return zero, err
	}
	if err := validateMySQLFenceObservation(request, authority.prior, authority.candidate, actions,
		checkpoint.RecordedAt, reviewedMySQLFenceAttachIDs(authority.grant.Inputs.Access)); err != nil {
		return zero, err
	}
	raw, err := encode(
		mysqlFenceReceiptKind,
		storedMySQLFenceReceipt{Attempt: ref, Request: request, GrantedAt: checkpoint.RecordedAt.UTC(),
			DisabledRevision: actions.disabledRevision, ShutdownRevision: actions.shutdownRevision},
	)
	if err != nil {
		return zero, err
	}
	effect := authority.grant.Effect
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: evidence(raw, effect.Plan)}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{GrantRevision: request.GrantRevision, Receipt: receipt},
		at,
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	additional := workqueue.Change{Conditions: append(actions.conditions, keyvalue.Condition{Key: receiptKey}),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: receiptKey, Value: raw}}}
	joined, err := workqueue.JoinChanges(prepared.Change, authority.grant.Change, additional)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return PreparedMySQLFenceReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func (repository *Repository) readCommittedMySQLConnectedAbsence(ctx context.Context, ref AttemptRef, loaded snapshot,
	inputs InstanceInputs, dormant executionplan.DormantBackingCandidate, at time.Time,
) ([]keyvalue.Condition, error) {
	_, prior, err := inputs.validate(loaded.state.Plan, ref.Executor.HostID)
	if err != nil || prior.Runtime != nil || prior.Absence == nil {
		return nil, conflict("committed MySQL absence proof has no exact reviewed absence scope")
	}
	revision := loaded.view.Work.ReadRevision
	fence := loaded.state.Cutover.Receipts[1]
	saved, recorded, guards, err := readMySQLCommittedReceipt[storedMySQLFenceReceipt](ctx, repository, ref, revision,
		fence, mysqlFenceReceiptKey(ref.WorkID), mysqlFenceReceiptKind)
	if err != nil {
		return nil, err
	}
	request := saved.Request
	if fence.Effect.Step != change.FenceOriginal || fence.Effect.Sequence != 2 || saved.Attempt != ref ||
		request.GrantRevision != guards[2].ModRevision || request.Present != nil ||
		saved.DisabledRevision != 0 || saved.ShutdownRevision != 0 || saved.GrantedAt.IsZero() ||
		request.ObservedAt.Before(saved.GrantedAt) || request.ObservedAt.After(at) {
		return nil, conflict("saved MySQL absence proof differs from its original fence")
	}
	if _, _, err := reopenMySQLFinalDataFence(ref, loaded.view.Attempt.Attempt, fence, saved, recorded, at); err != nil {
		return nil, err
	}
	if err := validateMySQLFenceAbsence(request.Absence, prior.Absence, dormant, reviewedMySQLFenceAttachIDs(inputs.Access)); err != nil {
		return nil, err
	}
	actions, err := repository.readMySQLFenceActions(ctx, ref, revision, request.GrantRevision,
		change.FenceTarget{}, change.MySQLFenceStorage{})
	if err != nil {
		return nil, err
	}
	return repository.readInstanceOwnerGuards(ctx, loaded, append(guards, actions.conditions...))
}

func (repository *Repository) replayMySQLFenceReceipt(ctx context.Context, ref AttemptRef, revision int64, at time.Time,
	request MySQLFenceReceiptRequest, receipt change.Receipt, value *keyvalue.KeyValue,
) (PreparedMySQLFenceReceipt, error) {
	var zero PreparedMySQLFenceReceipt
	key := mysqlFenceReceiptKey(ref.WorkID)
	stored, err := decode[storedMySQLFenceReceipt](mysqlFenceReceiptKind, value, key, revision)
	if err != nil || value.Version != 1 || stored.Attempt != ref || stored.Recovery != "" ||
		stored.Request.GrantRevision != request.GrantRevision ||
		receipt.Effect.Step != change.FenceOriginal ||
		receipt.Effect.Sequence != 2 ||
		receipt.Proof != evidence(value.Value, receipt.Effect.Plan) {
		return zero, conflict("MySQL predecessor fence replay differs from the original native proof")
	}
	stored.Request = request
	raw, err := encode(mysqlFenceReceiptKind, stored)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	if !bytes.Equal(raw, value.Value) {
		return zero, conflict("MySQL predecessor fence cannot replace its first verified observation")
	}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{GrantRevision: request.GrantRevision, Receipt: receipt},
		at,
	)
	if err != nil {
		return zero, err
	}
	if prepared.ReplayRevision != value.ModRevision {
		return zero, conflict("MySQL predecessor proof was not committed with the original native receipt")
	}
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: value.ModRevision}})
	if err != nil {
		return zero, err
	}
	return PreparedMySQLFenceReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func validateMySQLFenceObservation(
	request MySQLFenceReceiptRequest,
	prior executionplan.BackingInstancePriorProof,
	candidate executionplan.DormantBackingCandidate,
	actions mysqlFenceActionSet,
	grantedAt time.Time,
	reviewedAttachIDs []string,
) error {
	if !separateMySQLFenceRuntime(candidate, prior) {
		return conflict("MySQL predecessor proof overlaps or lacks the original approved runtime")
	}
	if original := prior.Runtime; original != nil {
		present, target := request.Present, original.Target
		if present == nil || request.Absence != nil || !present.Storage.Valid() ||
			mySQLFenceStorageOverlaps(present.Storage, candidate) ||
			present.ContainerID != target.ContainerID ||
			present.Status != "exited" ||
			!present.RestartDisabled ||
			!present.StartedAt.Equal(target.StartedAt) ||
			present.ExitCode != 0 ||
			present.FinishedAt.Before(target.StartedAt) ||
			present.FinishedAt.Before(grantedAt) ||
			present.FinishedAt.After(request.ObservedAt) ||
			actions.shutdownRevision <= request.GrantRevision ||
			actions.shutdown.Target != target ||
			actions.shutdown.Storage != present.Storage ||
			actions.shutdown.EngineLogPrefix != present.EngineLogPrefix ||
			!present.EngineLogPrefix.Valid() ||
			present.EngineShutdownSHA256 == ([sha256.Size]byte{}) ||
			present.EngineShutdownSHA256 == present.EngineLogPrefix.SHA256 ||
			!mysqlOriginalRestartDisabled(target) && (actions.disabledRevision <= request.GrantRevision ||
				actions.disabledRevision >= actions.shutdownRevision) {
			return conflict("MySQL predecessor requires its exact graceful engine shutdown and restart exclusion")
		}
		return nil
	}
	if request.Present != nil || actions.disabledRevision != 0 || actions.shutdownRevision != 0 {
		return conflict("MySQL missing-primary census cannot acknowledge a predecessor mutation")
	}
	return validateMySQLFenceAbsence(request.Absence, prior.Absence, candidate, reviewedAttachIDs)
}

func validateMySQLFenceAbsence(observed *change.MySQLFenceAbsence, prior *change.DirectPredecessorAbsence,
	candidate executionplan.DormantBackingCandidate, reviewedAttachIDs []string,
) error {
	if observed == nil || prior == nil || observed.ProjectID != prior.ProjectID ||
		observed.EnvironmentID != prior.EnvironmentID ||
		observed.ServiceID != prior.ServiceID ||
		observed.ConsumerNetworkID != prior.ConsumerNetworkID ||
		observed.DormantCandidateID != candidate.ContainerID ||
		!slices.Equal(observed.CheckedAttachIDs, reviewedAttachIDs) ||
		len(reviewedAttachIDs) == 0 && len(observed.CheckedConsumerIDs) != 0 ||
		len(reviewedAttachIDs) != 0 && prior.ConsumerDockerID == "" ||
		prior.ConsumerDockerID != "" && observed.ConsumerDockerID != prior.ConsumerDockerID {
		return conflict("MySQL missing-primary census differs from the approved consumer scope")
	}
	raw, err := hex.DecodeString(observed.ConsumerDockerID)
	if err != nil || len(raw) != sha256.Size || hex.EncodeToString(raw) != observed.ConsumerDockerID {
		return conflict("MySQL missing-primary census lacks an exact consumer network identity")
	}
	var original, retainedVolume string
	if prior.PriorRuntime != nil {
		original = prior.PriorRuntime.ContainerID
	}
	if prior.RetainedVolume != nil {
		retainedVolume = prior.RetainedVolume.ID
	}
	if observed.PriorContainerID != original {
		return conflict("MySQL missing-primary census dropped the last declared runtime")
	}
	previousAttach := ""
	for _, id := range observed.CheckedAttachIDs {
		if ids.Validate(ids.KindAttach, id) != nil || id <= previousAttach {
			return conflict("MySQL missing-primary census has an invalid reviewed Attach identity")
		}
		previousAttach = id
	}
	previousContainer := ""
	for _, id := range observed.CheckedConsumerIDs {
		raw, err := hex.DecodeString(id)
		if err != nil || len(raw) != sha256.Size || hex.EncodeToString(raw) != id || id <= previousContainer ||
			id == original || id == candidate.ContainerID {
			return conflict("MySQL missing-primary census has an invalid or conflicting consumer runtime")
		}
		previousContainer = id
	}
	volumeFound, previous := false, ""
	for _, id := range observed.ObservedVolumeIDs {
		if id <= previous || id != candidate.DataVolumeID && id != retainedVolume {
			return conflict("MySQL missing-primary census has an ambiguous storage inventory")
		}
		volumeFound = volumeFound || id == candidate.DataVolumeID
		previous = id
	}
	if !volumeFound {
		return conflict("MySQL missing-primary census did not observe the verified dormant volume")
	}
	return nil
}
