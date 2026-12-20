package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresRollbackOriginalEndpointKind = environmentprojection.BackingPostgresRollbackEndpointKind
	postgresRollbackOriginalServingKind  = environmentprojection.BackingPostgresRollbackWitnessKind
)

type PostgresRollbackOriginalServingRequest struct {
	StartedRevision     int64                          `json:"started_revision"`
	Original            PostgresRollbackStartedRuntime `json:"original"`
	Candidate           PostgresFencePresent           `json:"candidate"`
	StableAlias         string                         `json:"alias"`
	NetworkName         string                         `json:"network"`
	ServerVersion       string                         `json:"server_version"`
	PostmasterStartedAt time.Time                      `json:"postmaster_started_at"`
	Primary             bool                           `json:"primary"`
	CheckedAt           time.Time                      `json:"checked_at"`
	ObservedAt          time.Time                      `json:"observed_at"`
}

type storedPostgresRollbackOriginalEndpoint struct {
	Attempt         AttemptRef                     `json:"attempt"`
	StartedRevision int64                          `json:"started_revision"`
	Original        PostgresRollbackStartedRuntime `json:"original"`
	Candidate       PostgresFencePresent           `json:"candidate"`
	StableAlias     string                         `json:"alias"`
	NetworkName     string                         `json:"network"`
	CheckedAt       time.Time                      `json:"checked_at"`
	ObservedAt      time.Time                      `json:"observed_at"`
	RecordedAt      time.Time                      `json:"recorded_at"`
}

type storedPostgresRollbackOriginalServing struct {
	Attempt       AttemptRef                             `json:"attempt"`
	Request       PostgresRollbackOriginalServingRequest `json:"request"`
	EndpointProof workexecution.Input                    `json:"endpoint_proof"`
	RecordedAt    time.Time                              `json:"recorded_at"`
}

func (saved storedPostgresRollbackOriginalServing) witness() environmentprojection.BackingPostgresRollbackWitness {
	request := saved.Request
	return environmentprojection.BackingPostgresRollbackWitness{
		Attempt: environmentprojection.BackingPostgresRollbackAttempt(
			saved.Attempt,
		), EndpointProof: saved.EndpointProof,
		RecordedAt: saved.RecordedAt, Request: environmentprojection.BackingPostgresRollbackServing{
			StartedRevision: request.StartedRevision, Original: environmentprojection.BackingPostgresRollbackStarted(request.Original),
			Candidate:   environmentprojection.BackingPostgresRollbackFenced(request.Candidate),
			StableAlias: request.StableAlias, NetworkName: request.NetworkName, ServerVersion: request.ServerVersion,
			PostmasterStartedAt: request.PostmasterStartedAt, Primary: request.Primary, CheckedAt: request.CheckedAt, ObservedAt: request.ObservedAt,
		},
	}
}

type PreparedPostgresRollbackOriginalServing struct {
	PreparedReceipt
	Endpoint   change.RollbackReceipt
	Serving    change.RollbackReceipt
	RecordedAt time.Time
}

func postgresRollbackOriginalEndpointKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/original-endpoint"
}

func postgresRollbackOriginalServingKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/original-serving"
}

// PrepareDirectPostgresRollbackOriginalServing records the authenticated
// Agent's bracketed read-only Direct endpoint and PostgreSQL readiness
// witness. Neither receipt grants another host action or settles the Task.
func (repository *Repository) PrepareDirectPostgresRollbackOriginalServing(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request PostgresRollbackOriginalServingRequest,
	at time.Time,
) (PreparedPostgresRollbackOriginalServing, error) {
	var zero PreparedPostgresRollbackOriginalServing
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	if loaded.enabled == nil || loaded.receipt == nil || loaded.state.Plan.Mode != change.Direct ||
		view.Work.Item.Item.Phase != workexecution.Running || view.Attempt.Attempt.StartedAt == nil ||
		!backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, conflict("PostgreSQL rollback serving readback requires its exact committed original start")
	}
	actions, err := repository.readPostgresRollbackFenceActions(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if actions.DisabledRevision != loaded.receipt.DisabledRevision ||
		actions.ShutdownRevision != loaded.receipt.ShutdownRevision {
		return zero, conflict("PostgreSQL rollback serving readback requires its committed candidate fence actions")
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, view)
	if err != nil {
		return zero, err
	}
	return preparePostgresRollbackOriginalServingReceipts(
		loaded,
		ref,
		request,
		at,
		append(append(loaded.guards, actions.Conditions...), claims...),
	)
}

func validatePostgresRollbackOriginalServing(
	request PostgresRollbackOriginalServingRequest,
	source PostgresRollbackSource,
	started storedPostgresRollbackOriginalStarted,
	startedRevision int64,
	deadline, at time.Time,
) error {
	version, err := postgres16protocol.ParseServerVersion(request.ServerVersion)
	if request.StartedRevision <= 0 || request.StartedRevision != startedRevision ||
		request.Original != started.Request.Original || request.Candidate != started.Request.Candidate ||
		request.StableAlias != backingendpoint.New(
			source.Forward.Service,
		) || request.NetworkName != source.Serving.Candidate.Network ||
		!request.Primary || err != nil || version != request.ServerVersion ||
		!backupruntime.ValidBackupRuntimeInstant(request.PostmasterStartedAt) ||
		request.PostmasterStartedAt.Before(request.Original.StartedAt.Truncate(time.Microsecond)) ||
		!backupruntime.ValidBackupRuntimeInstant(
			request.CheckedAt,
		) || request.CheckedAt.Before(started.Request.ObservedAt) ||
		!backupruntime.ValidBackupRuntimeInstant(request.ObservedAt) || request.ObservedAt.Before(request.CheckedAt) ||
		request.ObservedAt.Before(request.PostmasterStartedAt) || !request.ObservedAt.Before(deadline) ||
		!backupruntime.ValidBackupRuntimeInstant(
			at,
		) || request.ObservedAt.After(at) || at.Sub(request.CheckedAt) > postgresRollbackPreflightAge {
		return conflict(
			"PostgreSQL rollback serving readback differs from the original generation, unique Direct endpoint or new primary boot",
		)
	}
	return nil
}

func rollbackEndpointRecord(
	ref AttemptRef,
	request PostgresRollbackOriginalServingRequest,
	at time.Time,
) storedPostgresRollbackOriginalEndpoint {
	return storedPostgresRollbackOriginalEndpoint{Attempt: ref, StartedRevision: request.StartedRevision,
		Original: request.Original, Candidate: request.Candidate, StableAlias: request.StableAlias, NetworkName: request.NetworkName,
		CheckedAt: request.CheckedAt, ObservedAt: request.ObservedAt, RecordedAt: at}
}

func preparePostgresRollbackOriginalServingReceipts(loaded postgresRollbackSnapshot, ref AttemptRef,
	request PostgresRollbackOriginalServingRequest, at time.Time, guards []keyvalue.Condition,
) (PreparedPostgresRollbackOriginalServing, error) {
	var zero PreparedPostgresRollbackOriginalServing
	if saved := loaded.serving; saved != nil {
		if saved.Request != request || at.Before(saved.RecordedAt) {
			return zero, conflict("PostgreSQL rollback serving readback was already recorded with different evidence")
		}
		return PreparedPostgresRollbackOriginalServing{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: loaded.servingRevision},
			Endpoint:   loaded.state.Progress.Receipts[3],
			Serving:    loaded.state.Progress.Receipts[4],
			RecordedAt: saved.RecordedAt,
		}, nil
	}
	view, state := loaded.view, loaded.state
	if err := validatePostgresRollbackOriginalServing(request, loaded.source, *loaded.enabled, loaded.enabledRevision,
		view.Attempt.Attempt.Deadline, at); err != nil {
		return zero, err
	}
	if state.Plan.Mode != change.Direct || len(state.Progress.Receipts) != 3 || state.Progress.Pending != nil ||
		!at.Before(view.Attempt.Attempt.Deadline) || !at.Before(view.Work.Task.Task.Deadline) {
		return zero, conflict("PostgreSQL rollback serving readback requires its unmodified enabled Direct state")
	}
	servingEvent := storedPostgresRollbackOriginalServing{Attempt: ref, Request: request, RecordedAt: at}
	endpoint, err := environmentprojection.EncodeBackingPostgresRollbackEndpoint(servingEvent.witness())
	if err != nil {
		return zero, err
	}
	defer clear(endpoint)
	progress, endpointReceipt, err := acknowledgePostgresRollbackObservation(state, change.SwitchToOriginal, endpoint)
	if err != nil {
		return zero, err
	}
	servingEvent.EndpointProof = endpointReceipt.Proof
	serving, err := environmentprojection.EncodeBackingPostgresRollbackWitness(servingEvent.witness())
	if err != nil {
		return zero, err
	}
	defer clear(serving)
	state.Progress = progress
	progress, servingReceipt, err := acknowledgePostgresRollbackObservation(
		state,
		change.VerifyOriginalServing,
		serving,
	)
	if err != nil {
		return zero, err
	}
	state.Progress = progress
	stateValue, err := encode(postgresRollbackStateKind, state)
	if err != nil {
		return zero, err
	}
	defer clear(stateValue)
	// Both ordered read-only receipts share one native checkpoint transition.
	// The final proof contains the preceding endpoint proof.
	checkpoint, err := workqueue.PrepareCheckpoint(
		view.Work.Item,
		view.Attempt,
		view.Checkpoint,
		workexecution.Checkpoint{
			AttemptID: ref.AttemptID, Sequence: 6, RecordedAt: at, Evidence: servingReceipt.Proof,
			StageID: postgresRollbackStageID(view.Work.Task.Task, change.VerifyOriginalServing),
		},
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(checkpoint.Mutations)
	prepared, err := workqueue.JoinChanges(
		checkpoint,
		workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: postgresRollbackStateKey(ref.WorkID), Value: stateValue},
			{Type: keyvalue.MutationPut, Key: postgresRollbackOriginalEndpointKey(ref.WorkID), Value: endpoint},
			{Type: keyvalue.MutationPut, Key: postgresRollbackOriginalServingKey(ref.WorkID), Value: serving},
		}},
	)
	if err != nil {
		return zero, err
	}
	if err := validatePostgresRollbackCheckpointBounds(prepared.Conditions, prepared.Mutations); err != nil {
		return zero, err
	}
	prepared.Mutations = keyvalue.CloneMutations(prepared.Mutations)
	return PreparedPostgresRollbackOriginalServing{PreparedReceipt: PreparedReceipt{Change: prepared},
		Endpoint: endpointReceipt, Serving: servingReceipt, RecordedAt: at}, nil
}

func acknowledgePostgresRollbackObservation(state storedPostgresRollback, step change.RollbackStep, event []byte) (
	change.RollbackCutover, change.RollbackReceipt, error,
) {
	progress, err := state.Progress.Begin(state.Plan)
	if err != nil {
		return change.RollbackCutover{}, change.RollbackReceipt{}, err
	}
	effect := *progress.Pending
	if effect.Step != step {
		return change.RollbackCutover{}, change.RollbackReceipt{}, conflict(
			"PostgreSQL rollback readback is not the next canonical observation",
		)
	}
	receipt := change.RollbackReceipt{Effect: effect, Observed: effect.Target, Proof: evidence(event, progress.Plan)}
	progress, err = progress.Acknowledge(state.Plan, receipt)
	return progress, receipt, err
}

func openPostgresRollbackOriginalServing(
	ref AttemptRef,
	view workqueue.ResumeView,
	state storedPostgresRollback,
	source PostgresRollbackSource,
	started *storedPostgresRollbackOriginalStarted,
	startedRevision int64,
	endpointValue, servingValue *keyvalue.KeyValue,
	stateRevision, revision int64,
) (*storedPostgresRollbackOriginalServing, int64, error) {
	if len(state.Progress.Receipts) < 4 && endpointValue == nil && servingValue == nil {
		return nil, 0, nil
	}
	if state.Plan.Mode != change.Direct || len(state.Progress.Receipts) != 5 || state.Progress.Pending != nil ||
		started == nil ||
		startedRevision >= stateRevision ||
		endpointValue == nil ||
		servingValue == nil ||
		endpointValue.Version != 1 ||
		servingValue.Version != 1 ||
		endpointValue.ModRevision != stateRevision ||
		servingValue.ModRevision != stateRevision {
		return nil, 0, conflict(
			"PostgreSQL rollback endpoint and serving observations differ from their committed progress",
		)
	}
	saved, err := decode[storedPostgresRollbackOriginalServing](postgresRollbackOriginalServingKind, servingValue,
		postgresRollbackOriginalServingKey(ref.WorkID), revision)
	if err != nil || saved.Attempt != ref ||
		validatePostgresRollbackOriginalServing(
			saved.Request,
			source,
			*started,
			startedRevision,
			view.Attempt.Attempt.Deadline,
			saved.RecordedAt,
		) != nil {
		return nil, 0, conflict("PostgreSQL rollback serving readback lost exact endpoint or PostgreSQL proof")
	}
	endpoint, err := decode[storedPostgresRollbackOriginalEndpoint](postgresRollbackOriginalEndpointKind, endpointValue,
		postgresRollbackOriginalEndpointKey(ref.WorkID), revision)
	endpointReceipt, servingReceipt, checkpoint := state.Progress.Receipts[3], state.Progress.Receipts[4], view.Checkpoint
	if err != nil || endpoint != rollbackEndpointRecord(ref, saved.Request, saved.RecordedAt) ||
		endpointReceipt.Proof != evidence(
			endpointValue.Value,
			state.Progress.Plan,
		) || saved.EndpointProof != endpointReceipt.Proof ||
		servingReceipt.Proof != evidence(servingValue.Value, state.Progress.Plan) || checkpoint.Record == nil ||
		checkpoint.Revision != stateRevision || checkpoint.Record.AttemptID != ref.AttemptID || checkpoint.Record.Sequence != 6 ||
		checkpoint.Record.Evidence != servingReceipt.Proof || checkpoint.Record.StageID != postgresRollbackStageID(view.Work.Task.Task, change.VerifyOriginalServing) ||
		!checkpoint.Record.RecordedAt.Equal(saved.RecordedAt) {
		return nil, 0, conflict(
			"PostgreSQL rollback observations differ from their linked endpoint and serving checkpoint",
		)
	}
	return &saved, servingValue.ModRevision, nil
}
