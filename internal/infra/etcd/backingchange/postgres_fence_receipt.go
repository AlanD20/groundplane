package backingchange

import (
	"bytes"
	"context"
	"encoding/hex"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresFenceReceiptKind = "backing-change-postgres-fence-receipt"

type PostgresFenceReceiptRequest struct {
	GrantRevision int64                 `json:"grant_revision"`
	ObservedAt    time.Time             `json:"observed_at"`
	Present       *PostgresFencePresent `json:"present,omitempty"`
	Absence       *PostgresFenceAbsence `json:"absence,omitempty"`
}

type PostgresFencePresent struct {
	ContainerID     string                         `json:"container_id"`
	Status          string                         `json:"status"`
	RestartDisabled bool                           `json:"restart_disabled"`
	StartedAt       time.Time                      `json:"started_at"`
	FinishedAt      time.Time                      `json:"finished_at"`
	ExitCode        int                            `json:"exit_code"`
	Storage         change.PostgresStorageIdentity `json:"storage"`
}

type PostgresFenceAbsence struct {
	ProjectID          string   `json:"project_id"`
	EnvironmentID      string   `json:"environment_id"`
	ServiceID          string   `json:"service_id"`
	PriorContainerID   string   `json:"prior_container_id,omitempty"`
	ConsumerNetworkID  string   `json:"consumer_network_id"`
	ConsumerDockerID   string   `json:"consumer_docker_id,omitempty"`
	DormantCandidateID string   `json:"dormant_candidate_id"`
	CheckedConsumerIDs []string `json:"checked_consumer_ids,omitempty"`
	ObservedVolumeIDs  []string `json:"observed_volume_ids"`
	PrivateDockerID    string   `json:"private_docker_id,omitempty"`
	InactiveProxyID    string   `json:"inactive_proxy_id,omitempty"`
	InactiveProxyEpoch uint64   `json:"inactive_proxy_epoch,omitempty"`
}

type PreparedPostgresFenceReceipt struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedPostgresFenceReceipt struct {
	Attempt          AttemptRef                  `json:"attempt"`
	Request          PostgresFenceReceiptRequest `json:"request"`
	DisabledRevision int64                       `json:"disabled_revision,omitempty"`
	ShutdownRevision int64                       `json:"shutdown_revision,omitempty"`
}

func postgresFenceReceiptKey(workID string) string {
	return StateKey(workID) + "/postgres-fence/verified"
}

// PreparePostgresFenceReceipt binds a trusted Agent's fresh adapter proof to
// the exact restore grant and stores it atomically with the native checkpoint.
// The caller joins authenticated session guards before committing or replay
// confirmation. The proof establishes predecessor exclusion for a historical
// instance restore and contains no replication or final-commit assertion.
func (repository *Repository) PreparePostgresFenceReceipt(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresFenceReceiptRequest, at time.Time,
) (PreparedPostgresFenceReceipt, error) {
	var zero PreparedPostgresFenceReceipt
	if request.GrantRevision <= 0 || request.ObservedAt.IsZero() ||
		(request.Present == nil) == (request.Absence == nil) {
		return zero, conflict("PostgreSQL predecessor fence receipt requires exactly one runtime or census observation")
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
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if (plan.Mode != change.Direct && plan.Mode != change.Managed) || !plan.Operation.ReplacesFromRecoveryPoint() ||
		len(cutover.Receipts) == 0 ||
		cutover.Receipts[0].Effect.Step != change.VerifyCandidate {
		return zero, conflict("PostgreSQL predecessor receipt requires a restore with a verified candidate")
	}
	key := postgresFenceReceiptKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	if len(cutover.Receipts) > 1 {
		return repository.replayPostgresFenceReceipt(
			ctx,
			ref,
			revision,
			at,
			request,
			cutover.Receipts[1],
			key,
			values[0],
		)
	}
	if values[0] != nil || cutover.Pending == nil || cutover.Pending.Step != change.FenceOriginal ||
		loaded.stateRevision != request.GrantRevision || loaded.view.Checkpoint.Record == nil ||
		request.ObservedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) || request.ObservedAt.After(at) ||
		!request.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, conflict("PostgreSQL predecessor receipt differs from the pending grant or its observation window")
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, cutover.Pending.Sequence, at)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(grant.Inputs)
	if grant.ReplayRevision != request.GrantRevision || grant.Effect != *cutover.Pending {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, conflict("PostgreSQL predecessor verification requires its original committed fence grant")
	}
	var prior executionplan.BackingInstancePriorProof
	var target change.FenceTarget
	var reviewedStorage change.PostgresStorageIdentity
	var managedAbsence *change.ManagedPostgresPredecessorAbsence
	priorContainerID := ""
	if plan.Mode == change.Managed && plan.PriorAbsence != nil {
		opened, err := repository.openManagedPostgresFenceAbsence(ctx, ref, loaded, grant.Inputs)
		if err != nil {
			return zero, err
		}
		managedAbsence, priorContainerID = &opened, opened.Topology.Primary.ContainerID
	} else if plan.Mode == change.Managed || plan.Operation == change.ReplaceWithDatabase {
		target, reviewedStorage, err = repository.openPostgresPresentFenceTarget(ctx, ref, revision, loaded, grant.Inputs)
		if err != nil {
			return zero, err
		}
		if request.Present == nil || request.Present.Storage != reviewedStorage {
			return zero, conflict("PostgreSQL predecessor fence differs from the original reviewed storage")
		}
		priorContainerID = target.ContainerID
	} else {
		_, prior, err = grant.Inputs.validate(plan, ref.Executor.HostID)
		if err != nil {
			return zero, err
		}
		if prior.Runtime != nil {
			target = prior.Runtime.Target
			priorContainerID = target.ContainerID
		} else if prior.Absence != nil && prior.Absence.PriorRuntime != nil {
			priorContainerID = prior.Absence.PriorRuntime.ContainerID
		}
	}
	candidate, candidateGuards, err := repository.postgresFenceCandidate(ctx, ref, revision, loaded, priorContainerID)
	if err != nil {
		return zero, err
	}
	var storage change.PostgresStorageIdentity
	if request.Present != nil {
		storage = request.Present.Storage
	}
	actions, err := repository.readPostgresFenceActions(ctx, ref, revision, request.GrantRevision, target, storage)
	if err != nil {
		return zero, err
	}
	grantedAt := loaded.view.Checkpoint.Record.RecordedAt
	if !actions.validAdmissionWindow(grantedAt, at) {
		return zero, conflict("PostgreSQL predecessor fence receipt has an invalid recorded action admission time")
	}
	if managedAbsence != nil {
		if request.Present != nil || actions.DisabledRevision != 0 || actions.ShutdownRevision != 0 {
			return zero, conflict("Managed PostgreSQL predecessor absence cannot consume an original runtime action")
		}
		err = validateManagedPostgresFenceAbsence(request.Absence, *managedAbsence, candidate)
	} else if plan.Mode == change.Managed || plan.Operation == change.ReplaceWithDatabase {
		err = validatePostgresFencePresent(request, target, candidate, actions, grantedAt)
	} else {
		err = validatePostgresFenceObservation(request, prior, candidate, actions, grantedAt)
	}
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresFenceReceiptKind, storedPostgresFenceReceipt{Attempt: ref, Request: request,
		DisabledRevision: actions.DisabledRevision, ShutdownRevision: actions.ShutdownRevision})
	if err != nil {
		return zero, err
	}
	report := Report{GrantRevision: request.GrantRevision, Receipt: change.Receipt{Effect: grant.Effect,
		Observed: grant.Effect.Target, Proof: evidence(raw, grant.Effect.Plan)}}
	prepared, err := repository.PrepareReceipt(ctx, ref, revision, report, at)
	if err != nil {
		clear(raw)
		return zero, err
	}
	additional := workqueue.Change{Conditions: append(candidateGuards, actions.Conditions...)}
	additional.Conditions = append(additional.Conditions, keyvalue.Condition{Key: key})
	additional.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	joined, err := workqueue.JoinChanges(prepared.Change, grant.Change, additional)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return PreparedPostgresFenceReceipt{PreparedReceipt: prepared, Receipt: report.Receipt}, nil
}

func (repository *Repository) replayPostgresFenceReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	at time.Time,
	request PostgresFenceReceiptRequest,
	receipt change.Receipt,
	key string,
	value *keyvalue.KeyValue,
) (PreparedPostgresFenceReceipt, error) {
	var zero PreparedPostgresFenceReceipt
	retained, err := decode[storedPostgresFenceReceipt](postgresFenceReceiptKind, value, key, revision)
	if err != nil || value.Version != 1 || retained.Attempt != ref || receipt.Effect.Step != change.FenceOriginal ||
		receipt.Proof != evidence(value.Value, receipt.Effect.Plan) {
		return zero, conflict("retained PostgreSQL predecessor fence proof does not match the native receipt")
	}
	retained.Request = request
	raw, err := encode(postgresFenceReceiptKind, retained)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	if !bytes.Equal(raw, value.Value) {
		return zero, conflict("PostgreSQL predecessor fence report differs from the first accepted observation")
	}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: request.GrantRevision},
		at,
	)
	if err != nil {
		return zero, err
	}
	if prepared.ReplayRevision != value.ModRevision {
		return zero, conflict("PostgreSQL predecessor fence proof was not committed with its native receipt")
	}
	prepared.Change.Conditions = append(
		prepared.Change.Conditions,
		keyvalue.Condition{Key: key, ModRevision: value.ModRevision},
	)
	return PreparedPostgresFenceReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func validatePostgresFenceObservation(
	request PostgresFenceReceiptRequest,
	prior executionplan.BackingInstancePriorProof,
	candidate executionplan.DormantBackingCandidate,
	actions postgresFenceActions,
	grantedAt time.Time,
) error {
	if predecessor := prior.Runtime; predecessor != nil {
		return validatePostgresFencePresent(request, predecessor.Target, candidate, actions, grantedAt)
	}
	observed, sealed := request.Absence, prior.Absence
	if observed == nil || sealed == nil || observed.ProjectID != sealed.ProjectID ||
		observed.EnvironmentID != sealed.EnvironmentID ||
		observed.PrivateDockerID != "" ||
		observed.InactiveProxyID != "" ||
		observed.InactiveProxyEpoch != 0 ||
		observed.ServiceID != sealed.ServiceID ||
		observed.ConsumerNetworkID != sealed.ConsumerNetworkID ||
		observed.ConsumerDockerID != "" && observed.ConsumerDockerID != sealed.ConsumerDockerID ||
		observed.ConsumerDockerID == "" && len(observed.CheckedConsumerIDs) != 0 ||
		observed.DormantCandidateID != candidate.ContainerID ||
		observed.DormantCandidateID == "" {
		return conflict("PostgreSQL predecessor census differs from the sealed absence and verified dormant candidate")
	}
	var predecessorID, retainedVolumeID string
	if sealed.PriorRuntime != nil {
		predecessorID = sealed.PriorRuntime.ContainerID
	}
	if sealed.RetainedVolume != nil {
		retainedVolumeID = sealed.RetainedVolume.ID
	}
	if observed.PriorContainerID != predecessorID ||
		!slices.Contains(observed.ObservedVolumeIDs, candidate.DataVolumeID) {
		return conflict(
			"PostgreSQL predecessor census is missing captured runtime or dormant candidate storage identity",
		)
	}
	previous := ""
	for _, id := range observed.CheckedConsumerIDs {
		digest, err := hex.DecodeString(id)
		if len(digest) != 32 || err != nil || hex.EncodeToString(digest) != id || id <= previous ||
			id == predecessorID || id == candidate.ContainerID {
			return conflict("PostgreSQL predecessor census has an invalid or conflicting consumer identity")
		}
		previous = id
	}
	previous = ""
	for _, id := range observed.ObservedVolumeIDs {
		if ids.Validate(ids.KindVolume, id) != nil || id <= previous ||
			id != candidate.DataVolumeID && id != retainedVolumeID {
			return conflict("PostgreSQL predecessor census has an invalid or unexpected data volume")
		}
		previous = id
	}
	return nil
}

func validatePostgresFencePresent(request PostgresFenceReceiptRequest, target change.FenceTarget,
	candidate executionplan.DormantBackingCandidate, actions postgresFenceActions, grantedAt time.Time,
) error {
	present := request.Present
	if present == nil || !present.Storage.Valid() || target.Engine != change.Postgres ||
		present.ContainerID != target.ContainerID ||
		present.Storage.Device == candidate.DataDevice && present.Storage.Inode == candidate.DataInode ||
		present.Status != "exited" ||
		!present.RestartDisabled ||
		!present.StartedAt.Equal(target.StartedAt) ||
		present.ExitCode != 0 ||
		present.FinishedAt.IsZero() ||
		present.FinishedAt.Before(target.StartedAt) ||
		present.FinishedAt.After(request.ObservedAt) ||
		!postgresRestartOriginallyDisabled(target) && actions.DisabledRevision == 0 ||
		actions.ShutdownRevision != 0 && present.FinishedAt.Before(grantedAt) {
		return conflict("PostgreSQL predecessor fence requires the exact clean stopped runtime and restart authority")
	}
	return nil
}
