package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresCandidateEnabledKind = "backing-change-postgres-candidate-enabled"

type PostgresCandidateEnabledRequest struct {
	GrantRevision    int64                                         `json:"grant_revision"`
	DispatchRevision int64                                         `json:"dispatch_revision"`
	ObservedAt       time.Time                                     `json:"observed_at"`
	Started          executionplan.StartedBackingPostgresCandidate `json:"started"`
}

type PreparedPostgresCandidateEnabled struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedPostgresCandidateEnabled struct {
	Attempt        AttemptRef                      `json:"attempt"`
	Request        PostgresCandidateEnabledRequest `json:"request"`
	FinalDataProof workexecution.Input             `json:"final_data_proof"`
}

func postgresCandidateEnabledKey(workID string) string {
	return StateKey(workID) + "/postgres-enable/observed"
}

// PreparePostgresCandidateEnabled credits an authenticated process and Docker
// attachment observation after the sole admitted Start. The resulting write
// authority receipt does not attest protocol readiness or publish serving.
func (repository *Repository) PreparePostgresCandidateEnabled(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresCandidateEnabledRequest, at time.Time,
) (PreparedPostgresCandidateEnabled, error) {
	var zero PreparedPostgresCandidateEnabled
	request.Started.StartedAt, request.ObservedAt = request.Started.StartedAt.UTC(), request.ObservedAt.UTC()
	if request.GrantRevision <= 0 || request.DispatchRevision <= request.GrantRevision || request.ObservedAt.IsZero() ||
		request.Started.Validate() != nil || request.Started.StartedAt.After(request.ObservedAt) {
		return zero, conflict(
			"PostgreSQL candidate observation requires its exact grant, dispatch and running instance",
		)
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if (plan.Mode != change.Direct && plan.Mode != change.Managed) || !plan.Operation.ReplacesFromRecoveryPoint() ||
		len(cutover.Receipts) < 3 ||
		cutover.Receipts[2].Effect.Step != change.VerifyFinalData {
		return zero, conflict("PostgreSQL candidate observation requires verified final data for its restore")
	}
	finalData := cutover.Receipts[2]
	record := storedPostgresCandidateEnabled{Attempt: ref, Request: request, FinalDataProof: finalData.Proof}
	key := postgresCandidateEnabledKey(ref.WorkID)
	if len(cutover.Receipts) > 3 {
		receipt := cutover.Receipts[3]
		saved, savedRevision, guards, err := readPostgresRestoreEvidence[storedPostgresCandidateEnabled](
			ctx,
			repository,
			ref,
			revision,
			receipt,
			key,
			postgresCandidateEnabledKind,
		)
		if err != nil {
			return zero, err
		}
		if saved != record || receipt.Effect.Step != change.EnableCandidate {
			return zero, conflict("PostgreSQL start observation differs from its first accepted receipt")
		}
		prepared, err := repository.replayPostgresObservedReceipt(
			ctx,
			ref,
			revision,
			request.GrantRevision,
			savedRevision,
			at,
			receipt,
			guards,
		)
		if err != nil {
			return zero, err
		}
		return PreparedPostgresCandidateEnabled{PreparedReceipt: prepared, Receipt: receipt}, nil
	}
	grant, err := repository.preparePostgresObservationGrant(
		ctx,
		ref,
		revision,
		loaded,
		change.EnableCandidate,
		request.GrantRevision,
		request.ObservedAt,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(grant.Inputs)
	verified, _, guards, err := readPostgresRestoreEvidence[storedPostgresFinalData](ctx, repository, ref, revision,
		finalData, postgresFinalDataKey(ref.WorkID), postgresFinalDataKind)
	if err != nil {
		return zero, err
	}
	if verified.Attempt != ref || verified.Request.Candidate != request.Started.Prepared ||
		grant.Effect.After != finalData.Proof ||
		verified.Request.Artifact != *plan.RestoreArtifact ||
		verified.FenceProof != cutover.Receipts[1].Proof {
		return zero, conflict("started PostgreSQL candidate differs from the verified final restore data")
	}
	dispatchGuard, err := repository.requirePostgresStartAdmission(ctx, ref, revision, request, finalData.Proof,
		loaded.view.Checkpoint.Record.RecordedAt)
	if err != nil {
		return zero, err
	}
	if plan.Mode == change.Managed {
		authority, _, guard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return zero, err
		}
		if err := executionplan.ValidateManagedPostgresCandidateNetwork(request.Started, authority); err != nil {
			return zero, err
		}
		original, err := repository.openManagedPostgresEnabledPredecessor(ctx, ref, loaded, authority, grant.Inputs)
		if err != nil {
			return zero, err
		}
		if request.Started.EndpointID == original.PrimaryEndpointID ||
			request.Started.EndpointID == original.ProxyUpstreamEndpointID {
			return zero, conflict("PostgreSQL candidate start reuses an existing Managed endpoint")
		}
		guards = append(guards, guard)
	} else {
		_, prior, err := grant.Inputs.validate(plan, ref.Executor.HostID)
		if err != nil {
			return zero, err
		}
		if err := validatePostgresCandidateConsumerNetwork(request.Started, prior); err != nil {
			return zero, err
		}
	}
	fenceGuards, err := repository.readPostgresRestoreFenceProof(ctx, ref, revision, cutover.Receipts[1])
	if err != nil {
		return zero, err
	}
	candidate, candidateGuards, err := repository.postgresFenceCandidate(ctx, ref, revision, loaded, "")
	if err != nil {
		return zero, err
	}
	if candidate != request.Started.Prepared || cutover.Receipts[0].Observed != grant.Effect.Target {
		return zero, conflict("started PostgreSQL candidate differs from its committed dormant runtime")
	}
	raw, err := encode(postgresCandidateEnabledKind, record)
	if err != nil {
		return zero, err
	}
	guards = append(guards, fenceGuards...)
	guards = append(guards, candidateGuards...)
	guards = append(guards, dispatchGuard)
	prepared, receipt, err := repository.preparePostgresObservedReceipt(ctx, ref, revision, at, grant, key, raw, guards)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresCandidateEnabled{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func (repository *Repository) openManagedPostgresEnabledPredecessor(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	authority change.ManagedEndpointAuthority,
	inputs InstanceInputs,
) (change.ManagedPostgresTopology, error) {
	if loaded.state.Plan.PriorAbsence != nil {
		missing, err := repository.openManagedPostgresFenceAbsence(ctx, ref, loaded, inputs)
		return missing.Topology, err
	}
	return executionplan.OpenManagedPostgresPredecessor(loaded.state.Plan, authority, inputs.PriorRuntime)
}

func (repository *Repository) requirePostgresStartAdmission(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresCandidateEnabledRequest, finalDataProof workexecution.Input, grantAt time.Time,
) (keyvalue.Condition, error) {
	key := postgresCandidateStartKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(values)
	saved, err := decode[storedPostgresCandidateStart](postgresCandidateStartKind, values[0], key, revision)
	expected := PostgresCandidateStartRequest{GrantRevision: request.GrantRevision, Candidate: request.Started.Prepared}
	if err != nil || values[0].Version != 1 || values[0].ModRevision != request.DispatchRevision ||
		saved.Attempt != ref || saved.Request != expected || saved.FinalDataProof != finalDataProof ||
		saved.AdmittedAt.IsZero() || saved.AdmittedAt.Before(grantAt) || request.Started.StartedAt.Before(saved.AdmittedAt) {
		return keyvalue.Condition{}, conflict(
			"PostgreSQL candidate start was not observed within its exact durable dispatch window",
		)
	}
	return keyvalue.Condition{Key: key, ModRevision: request.DispatchRevision}, nil
}

func validatePostgresCandidateConsumerNetwork(started executionplan.StartedBackingPostgresCandidate,
	prior executionplan.BackingInstancePriorProof,
) error {
	var networkID, dockerID string
	if prior.Runtime != nil {
		networkID = prior.Runtime.ConsumerNetworkID
	} else if prior.Absence != nil {
		networkID, dockerID = prior.Absence.ConsumerNetworkID, prior.Absence.ConsumerDockerID
	}
	name, err := networkname.New(networkID)
	if err != nil || started.Network != name || dockerID != "" && started.NetworkID != dockerID {
		return conflict("PostgreSQL candidate attached outside the approved Direct consumer network")
	}
	return nil
}

func (repository *Repository) preparePostgresObservationGrant(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, step change.Step, grantRevision int64, observedAt, at time.Time,
) (PreparedInstanceGrant, error) {
	pending := loaded.state.Cutover.Pending
	if pending == nil || pending.Step != step || loaded.stateRevision != grantRevision ||
		loaded.view.Checkpoint.Record == nil || observedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		observedAt.After(at) || !observedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return PreparedInstanceGrant{}, conflict(
			"PostgreSQL observation differs from its pending grant or the observation window",
		)
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, pending.Sequence, at)
	if err != nil {
		return PreparedInstanceGrant{}, err
	}
	if grant.ReplayRevision != grantRevision || grant.Effect != *pending {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return PreparedInstanceGrant{}, conflict("PostgreSQL observation requires its original exact committed grant")
	}
	return grant, nil
}

func (repository *Repository) preparePostgresObservedReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	at time.Time,
	grant PreparedInstanceGrant,
	key string,
	raw []byte,
	guards []keyvalue.Condition,
) (PreparedReceipt, change.Receipt, error) {
	receipt := change.Receipt{
		Effect:   grant.Effect,
		Observed: grant.Effect.Target,
		Proof:    evidence(raw, grant.Effect.Plan),
	}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: grant.ReplayRevision},
		at,
	)
	if err != nil {
		clear(raw)
		return PreparedReceipt{}, change.Receipt{}, err
	}
	proof := workqueue.Change{Conditions: append(guards, keyvalue.Condition{Key: key}),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}
	joined, err := workqueue.JoinChanges(prepared.Change, grant.Change, proof)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return PreparedReceipt{}, change.Receipt{}, err
	}
	prepared.Change = joined
	return prepared, receipt, nil
}

func (repository *Repository) replayPostgresObservedReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision, grantRevision, recorded int64,
	at time.Time,
	receipt change.Receipt,
	guards []keyvalue.Condition,
) (PreparedReceipt, error) {
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: grantRevision},
		at,
	)
	if err != nil {
		return PreparedReceipt{}, err
	}
	if prepared.ReplayRevision != recorded {
		return PreparedReceipt{}, conflict("PostgreSQL observation was not recorded at its native receipt revision")
	}
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, guards)
	return prepared, err
}
