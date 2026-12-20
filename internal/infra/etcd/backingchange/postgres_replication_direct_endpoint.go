package backingchange

import (
	"context"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const postgresReplicationDirectEndpointKind = "backing-change-postgres-replication-direct-endpoint"
const postgresReplicationDirectEndpointSequence = 5

type storedPostgresReplicationDirectEndpoint struct {
	Attempt       AttemptRef                                                 `json:"attempt"`
	GrantRevision int64                                                      `json:"grant_revision"`
	Observation   executionplan.PostgresReplicationDirectEndpointObservation `json:"observation"`
	RecordedAt    time.Time                                                  `json:"recorded_at"`
	Recovery      *storedPostgresReplicationRecoveredDirectEndpoint          `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationDirectEndpoint struct {
	PreparedReceipt
	Receipt     change.Receipt
	Observation executionplan.PostgresReplicationDirectEndpointObservation
}

func postgresReplicationDirectEndpointKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-direct-endpoint"
}

// PreparePostgresReplicationDirectEndpointGrant reserves only the readback
// step. The Direct candidate's reviewed alias is already attached at Start.
func (repository *Repository) PreparePostgresReplicationDirectEndpointGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	at time.Time,
) (PreparedGrant, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PreparedGrant{}, err
	}
	active, guards, err := repository.readPostgresReplicationDirectEndpointAuthority(ctx, ref, revision, loaded, at)
	if err != nil {
		return PreparedGrant{}, err
	}
	return repository.preparePostgresReplicationDirectEndpointGrant(ctx, ref, revision, loaded, active, guards, at)
}

func (repository *Repository) preparePostgresReplicationDirectEndpointGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	active PreparedPostgresReplicationEnableCandidate,
	guards []keyvalue.Condition,
	at time.Time,
) (PreparedGrant, error) {
	var zero PreparedGrant
	if len(loaded.state.Cutover.Receipts) != postgresReplicationDirectEndpointSequence-1 {
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	grant, err := repository.PrepareGrant(ctx, ref, revision, postgresReplicationDirectEndpointSequence, at)
	if err != nil {
		return zero, err
	}
	if !matchesPostgresReplicationDirectEndpointEffect(grant.Effect, active) {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	key := postgresReplicationDirectEndpointKey(ref.WorkID)
	rows, err := repository.readExact(
		ctx,
		revision,
		key,
		ReceiptKey(ref.WorkID, postgresReplicationDirectEndpointSequence),
	)
	if err != nil {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil || rows[1] != nil {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	grant.Change.Conditions, err = JoinPostgresCredentialReadConditions(grant.Change.Conditions, guards,
		[]keyvalue.Condition{{Key: key}, {Key: ReceiptKey(ref.WorkID, postgresReplicationDirectEndpointSequence)}})
	if err != nil || len(grant.Change.Conditions)+len(grant.Change.Mutations) > keyvalue.MaximumOperations {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	return grant, nil
}

// PreparePostgresReplicationDirectEndpoint records an authenticated readback
// of the Direct alias and running primary. A nil request looks up an already
// committed observation; it cannot advance native progress on its own.
func (repository *Repository) PreparePostgresReplicationDirectEndpoint(
	ctx context.Context,
	ref AttemptRef,
	revision, switchRevision int64,
	request *executionplan.PostgresReplicationDirectEndpointObservation,
	at time.Time,
) (PreparedPostgresReplicationDirectEndpoint, error) {
	var zero PreparedPostgresReplicationDirectEndpoint
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	active, guards, err := repository.readPostgresReplicationDirectEndpointAuthority(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, err
	}
	if switchRevision <= active.ReplayRevision {
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	key := postgresReplicationDirectEndpointKey(ref.WorkID)
	if len(loaded.state.Cutover.Receipts) >= postgresReplicationDirectEndpointSequence {
		return repository.replayPostgresReplicationDirectEndpoint(
			ctx,
			ref,
			revision,
			switchRevision,
			at,
			loaded,
			active,
			guards,
			request,
		)
	}
	if request == nil || loaded.stateRevision != switchRevision || loaded.view.Checkpoint.Record == nil ||
		request.Serving.ObservedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		!validPostgresReplicationDirectEndpointObservation(*request, active, loaded, at, at) {
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	grant, err := repository.preparePostgresReplicationDirectEndpointGrant(
		ctx,
		ref,
		revision,
		loaded,
		active,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	if grant.ReplayRevision != switchRevision || len(grant.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	proof, err := request.Reference(grant.Effect)
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{Effect: grant.Effect, Observed: grant.Effect.Target, Proof: proof}
	native, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: switchRevision},
		at,
		change.SwitchEndpoint,
	)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			keyvalue.ClearMutationValues(native.Change.Mutations)
		}
	}()
	raw, err := encode(
		postgresReplicationDirectEndpointKind,
		storedPostgresReplicationDirectEndpoint{
			Attempt:       ref,
			GrantRevision: switchRevision,
			Observation:   *request,
			RecordedAt:    at,
		},
	)
	if err != nil {
		return zero, err
	}
	joined, err := workqueue.JoinChanges(native.Change, grant.Change, workqueue.Change{
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
	})
	if err != nil || native.ReplayRevision != 0 ||
		len(joined.Conditions)+len(joined.Mutations) > keyvalue.MaximumOperations {
		clear(raw)
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	keep = true
	native.Change = joined
	return PreparedPostgresReplicationDirectEndpoint{
		PreparedReceipt: native,
		Receipt:         receipt,
		Observation:     *request,
	}, nil
}

func (repository *Repository) replayPostgresReplicationDirectEndpoint(
	ctx context.Context,
	ref AttemptRef,
	revision, switchRevision int64,
	at time.Time,
	loaded snapshot,
	active PreparedPostgresReplicationEnableCandidate,
	guards []keyvalue.Condition,
	request *executionplan.PostgresReplicationDirectEndpointObservation,
) (PreparedPostgresReplicationDirectEndpoint, error) {
	var zero PreparedPostgresReplicationDirectEndpoint
	saved, receipt, committed, savedGuards, err := repository.readPostgresReplicationDirectEndpoint(
		ctx,
		ref,
		revision,
		loaded,
		active,
		at,
	)
	if err != nil {
		return zero, err
	}
	if saved.GrantRevision != switchRevision || request != nil && *request != saved.Observation {
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	native, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: switchRevision},
		at,
		change.SwitchEndpoint,
	)
	if err != nil {
		return zero, err
	}
	if native.ReplayRevision != committed || len(native.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(native.Change.Mutations)
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	native.Change.Conditions, err = JoinPostgresCredentialReadConditions(native.Change.Conditions, guards, savedGuards)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresReplicationDirectEndpoint{
		PreparedReceipt: native,
		Receipt:         receipt,
		Observation:     saved.Observation,
	}, nil
}

func (repository *Repository) readPostgresReplicationDirectEndpoint(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	active PreparedPostgresReplicationEnableCandidate,
	at time.Time,
) (storedPostgresReplicationDirectEndpoint, change.Receipt, int64, []keyvalue.Condition, error) {
	var zero storedPostgresReplicationDirectEndpoint
	const sequence = postgresReplicationDirectEndpointSequence
	if len(loaded.state.Cutover.Receipts) < sequence {
		return zero, change.Receipt{}, 0, nil, invalidPostgresReplicationDirectEndpoint()
	}
	key := postgresReplicationDirectEndpointKey(ref.WorkID)
	receipt := loaded.state.Cutover.Receipts[sequence-1]
	if !matchesPostgresReplicationDirectEndpointEffect(receipt.Effect, active) ||
		receipt.Observed != active.Receipt.Observed {
		return zero, change.Receipt{}, 0, nil, invalidPostgresReplicationDirectEndpoint()
	}
	keys := []string{key, ReceiptKey(ref.WorkID, sequence), GrantKey(ref.WorkID, sequence)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, change.Receipt{}, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 {
			return zero, change.Receipt{}, 0, nil, invalidPostgresReplicationDirectEndpoint()
		}
	}
	saved, err := decode[storedPostgresReplicationDirectEndpoint](
		postgresReplicationDirectEndpointKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || saved.Attempt != ref || saved.GrantRevision != rows[2].ModRevision ||
		saved.GrantRevision <= active.ReplayRevision || rows[0].ModRevision != rows[1].ModRevision ||
		rows[0].ModRevision <= saved.GrantRevision || rows[0].ModRevision > loaded.stateRevision ||
		!validStoredPostgresReplicationDirectEndpoint(saved, active, loaded, ref, rows[0].ModRevision, at) {
		return zero, change.Receipt{}, 0, nil, invalidPostgresReplicationDirectEndpoint()
	}
	proof, err := saved.Observation.Reference(receipt.Effect)
	if err != nil || proof != receipt.Proof {
		return zero, change.Receipt{}, 0, nil, invalidPostgresReplicationDirectEndpoint()
	}
	grant, grantErr := decode[storedGrant](grantKind, rows[2], keys[2], revision)
	native, receiptErr := decode[storedReceipt](receiptKind, rows[1], keys[1], revision)
	if grantErr != nil || grant.Attempt != ref || grant.Effect != receipt.Effect || receiptErr != nil ||
		native != (storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: saved.GrantRevision}}) {
		return zero, change.Receipt{}, 0, nil, invalidPostgresReplicationDirectEndpoint()
	}
	guards := []keyvalue.Condition{
		{Key: key, ModRevision: rows[0].ModRevision},
		{Key: keys[1], ModRevision: rows[1].ModRevision},
		{Key: keys[2], ModRevision: saved.GrantRevision},
	}
	return saved, receipt, rows[0].ModRevision, guards, nil
}

func validPostgresReplicationDirectEndpointObservation(
	observation executionplan.PostgresReplicationDirectEndpointObservation,
	active PreparedPostgresReplicationEnableCandidate,
	loaded snapshot,
	recordedAt, at time.Time,
) bool {
	observedAt := observation.Serving.ObservedAt
	return backupruntime.ValidBackupRuntimeInstant(recordedAt) && !recordedAt.After(at) &&
		!observedAt.After(recordedAt) && recordedAt.Sub(observedAt) <= postgresReplicationWriterFencePreflightAge &&
		observedAt.Before(
			loaded.view.Attempt.Attempt.Deadline,
		) && observation.Validate(loaded.state.Plan, active.Started) == nil
}

func matchesPostgresReplicationDirectEndpointEffect(
	effect change.Effect,
	active PreparedPostgresReplicationEnableCandidate,
) bool {
	return effect.Step == change.SwitchEndpoint && effect.Sequence == postgresReplicationDirectEndpointSequence &&
		effect.EndpointEpoch == 0 &&
		effect.Plan == active.Receipt.Effect.Plan &&
		effect.After == active.Receipt.Proof &&
		effect.Target == active.Receipt.Observed
}

func (repository *Repository) readPostgresReplicationDirectEndpointAuthority(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	at time.Time,
) (PreparedPostgresReplicationEnableCandidate, []keyvalue.Condition, error) {
	var zero PreparedPostgresReplicationEnableCandidate
	plan := loaded.state.Plan
	if plan.Operation != change.ChangeRuntime || plan.Mode != change.Direct || len(loaded.state.Cutover.Receipts) < 4 {
		return zero, nil, invalidPostgresReplicationDirectEndpoint()
	}
	active, err := repository.readPostgresReplicationEnabledServing(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, nil, err
	}
	runtime, runtimeGuards, err := repository.readPublishedPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
	if err != nil {
		return zero, nil, err
	}
	defer clear(runtime.GetCompose().GetCanonicalYaml())
	rows, err := repository.readExact(ctx, revision, GrantKey(ref.WorkID, 2))
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || rows[0].Version != 1 {
		return zero, nil, invalidPostgresReplicationDirectEndpoint()
	}
	fence, err := repository.readHistoricalPostgresReplicationWriterFenceObservation(
		ctx,
		ref,
		loaded,
		rows[0].ModRevision,
		at,
	)
	if err != nil {
		return zero, nil, err
	}
	if err := validatePostgresReplicationDirectEndpointRuntime(plan, active, runtime, fence.Observation.Intent.Binding); err != nil {
		return zero, nil, err
	}
	guards, err := JoinPostgresCredentialReadConditions(
		active.Change.Conditions,
		runtimeGuards,
		fence.Change.Conditions,
	)
	return active, guards, err
}

func validatePostgresReplicationDirectEndpointRuntime(
	plan change.Plan,
	active PreparedPostgresReplicationEnableCandidate,
	runtime *agentpb.BackingInstanceRuntime,
	binding change.PostgresReplicationWriterFenceBinding,
) error {
	candidate, started := active.Created.Candidate, active.Started
	compose := runtime.GetCompose()
	network, err := networkname.New(binding.Serving.Network)
	if err != nil || binding.Mode != change.Direct || started.Network != network ||
		started.NetworkID != binding.Serving.NetworkID ||
		started.EndpointID == binding.Serving.EndpointID ||
		candidate.Input != plan.CandidateInput ||
		candidate.DataVolumeID != plan.CandidateVolume ||
		candidate.ArtifactID != compose.GetArtifactId() ||
		candidate.LocalImageID != "sha256:"+hex.EncodeToString(runtime.GetLocalImageIdSha256()) ||
		len(compose.GetServices()) != 1 ||
		compose.GetServices()[0].GetServiceId() != plan.Service {
		return invalidPostgresReplicationDirectEndpoint()
	}
	target := change.FenceTarget{Engine: change.Postgres, ProjectID: plan.BackingProject, ServiceID: plan.Service,
		ComposeName: compose.GetServices()[0].GetComposeName(), ImageID: candidate.LocalImageID, DataVolumeID: candidate.DataVolumeID}
	return executionplan.ValidateDirectBackingStorage(target, compose, binding.Serving.Network)
}

func invalidPostgresReplicationDirectEndpoint() error {
	return conflict(
		"PostgreSQL Direct endpoint requires exact verified serving Start and a fresh stable-alias readback",
	)
}
