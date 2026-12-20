package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

const postgresReplicationVerifiedStandbyKind = "backing-change-postgres-replication-verified-standby"

type storedPostgresReplicationVerifiedStandby struct {
	Attempt             AttemptRef                                `json:"attempt"`
	Standby             change.PostgresReplicationVerifiedStandby `json:"standby"`
	ObservationRevision int64                                     `json:"observation_revision,omitempty"`
	RecordedAt          time.Time                                 `json:"recorded_at"`
}

type PreparedPostgresReplicationStandbyVerification struct {
	PreparedPostgresReplicationStandbyObservation
	Receipt             change.Receipt
	ObservationRevision int64
}

type PostgresReplicationVerifiedStandbyEvidence struct {
	Standby             change.PostgresReplicationVerifiedStandby
	Receipt             change.Receipt
	Revision            int64
	ObservationRevision int64
	ObservationAt       time.Time
	Conditions          []keyvalue.Condition
}

func postgresReplicationVerifiedStandbyKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-verified-standby"
}

// PreparePostgresReplicationStandbyVerification seals native VerifyCandidate
// and the private standby observation together. It grants no writer effect.
func (repository *Repository) PreparePostgresReplicationStandbyVerification(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *change.PostgresReplicationStandbyObservation,
	at time.Time,
) (PreparedPostgresReplicationStandbyVerification, error) {
	var zero PreparedPostgresReplicationStandbyVerification
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if plan.Operation != change.ChangeRuntime {
		return zero, invalidPostgresReplicationSlot()
	}
	if len(cutover.Receipts) > 0 {
		return repository.replayPostgresReplicationStandbyVerification(
			ctx,
			ref,
			loaded,
			verifyCandidateRevision,
			request,
			at,
		)
	}
	if request == nil || cutover.Pending == nil || cutover.Pending.Step != change.VerifyCandidate ||
		verifyCandidateRevision != loaded.stateRevision {
		return zero, invalidPostgresReplicationSlot()
	}
	observed, err := repository.PreparePostgresReplicationStandbyObservation(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		request,
		at,
	)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			keyvalue.ClearMutationValues(observed.Change.Mutations)
		}
	}()
	prepared := observed.preparation
	standby := change.PostgresReplicationVerifiedStandby{
		AttemptID:               ref.AttemptID,
		VerifyCandidateRevision: verifyCandidateRevision,
		CandidateInput:          plan.CandidateInput,
		CandidateVolume:         plan.CandidateVolume,
		CreatedRevision:         prepared.ReplayRevision,
		CreatedEvidence:         prepared.Evidence,
		Preparation:             prepared.Preparation,
		Created:                 prepared.Created,
		Observation:             observed.Observation,
		ObservationEvidence:     observed.Evidence,
		Slot:                    prepared.Slot,
		SourceFloor:             prepared.SourceFloor,
	}
	generation, err := validatePostgresReplicationVerifiedStandby(plan, ref, standby)
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{Effect: *cutover.Pending, Observed: generation, Proof: observed.Evidence}
	native, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: verifyCandidateRevision},
		at,
		change.VerifyCandidate,
	)
	if err != nil {
		return zero, err
	}
	defer func() {
		if !keep {
			keyvalue.ClearMutationValues(native.Change.Mutations)
		}
	}()
	key := postgresReplicationVerifiedStandbyKey(ref.WorkID)
	guards, err := JoinPostgresCredentialReadConditions(observed.Change.Conditions, native.Change.Conditions)
	if err != nil {
		return zero, err
	}
	guards, err = repository.requirePostgresReplicationProtectedSetupAbsence(ctx, revision, guards, key)
	if err != nil ||
		len(guards)+len(observed.Change.Mutations)+len(native.Change.Mutations)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationSlot()
	}
	record := storedPostgresReplicationVerifiedStandby{
		Attempt:             ref,
		Standby:             standby,
		ObservationRevision: observed.ReplayRevision,
		RecordedAt:          at.UTC(),
	}
	raw, err := encode(postgresReplicationVerifiedStandbyKind, record)
	if err != nil {
		return zero, err
	}
	observationRevision := observed.ReplayRevision
	observed.ReplayRevision = 0
	observed.Change.Conditions = guards
	observed.Change.Mutations = append(observed.Change.Mutations, native.Change.Mutations...)
	observed.Change.Mutations = append(
		observed.Change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw},
	)
	keep = true
	return PreparedPostgresReplicationStandbyVerification{PreparedPostgresReplicationStandbyObservation: observed,
		Receipt: receipt, ObservationRevision: observationRevision}, nil
}

func validatePostgresReplicationVerifiedStandby(
	plan change.Plan,
	ref AttemptRef,
	standby change.PostgresReplicationVerifiedStandby,
) (
	change.RuntimeGeneration, error,
) {
	var zero change.RuntimeGeneration
	reference, err := plan.Reference()
	if err != nil || plan.Operation != change.ChangeRuntime || plan.PriorRuntime == nil ||
		standby.AttemptID != ref.AttemptID || standby.Preparation.Plan != reference ||
		standby.CandidateInput != plan.CandidateInput || standby.CandidateVolume != plan.CandidateVolume {
		return zero, invalidPostgresReplicationSlot()
	}
	source, err := standby.Preparation.Source.Reference(plan.PriorRuntime.ID)
	if err != nil || source.Runtime != *plan.PriorRuntime || source.VolumeID != plan.PriorVolume ||
		standby.CandidateInput.ID == source.Runtime.ID {
		return zero, invalidPostgresReplicationSlot()
	}
	return standby.Generation()
}

func (repository *Repository) replayPostgresReplicationStandbyVerification(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	verifyCandidateRevision int64,
	request *change.PostgresReplicationStandbyObservation,
	at time.Time,
) (PreparedPostgresReplicationStandbyVerification, error) {
	saved, err := repository.readPostgresReplicationVerifiedStandby(ctx, ref, loaded, at)
	if err != nil {
		return PreparedPostgresReplicationStandbyVerification{}, err
	}
	observed := saved.Standby.Observation
	if saved.Standby.VerifyCandidateRevision != verifyCandidateRevision || request != nil && *request != observed {
		return PreparedPostgresReplicationStandbyVerification{}, invalidPostgresReplicationSlot()
	}
	prepared := PreparedPostgresReplicationStandbyObservation{
		Observation:    observed,
		Evidence:       saved.Standby.ObservationEvidence,
		RecordedAt:     saved.ObservationAt,
		ReplayRevision: saved.Revision,
	}
	prepared.Change.Conditions = saved.Conditions
	return PreparedPostgresReplicationStandbyVerification{PreparedPostgresReplicationStandbyObservation: prepared,
		Receipt: saved.Receipt, ObservationRevision: saved.ObservationRevision}, nil
}
