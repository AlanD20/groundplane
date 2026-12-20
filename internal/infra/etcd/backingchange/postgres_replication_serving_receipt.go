package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationVerifiedServingKind = environmentprojection.BackingPostgresRuntimeChangeServingWitnessKind

type storedPostgresReplicationServing struct {
	Attempt             AttemptRef             `json:"attempt"`
	Request             PostgresServingRequest `json:"request"`
	AccessProofRevision int64                  `json:"access_proof_revision,omitempty"`
}

func postgresReplicationVerifiedServingKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-verified-serving"
}

func (repository *Repository) preparePostgresReplicationServingReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	request PostgresServingRequest,
	at time.Time,
) (PreparedPostgresServingReceipt, error) {
	var zero PreparedPostgresServingReceipt
	cutover := loaded.state.Cutover
	if len(cutover.Receipts) == 6 {
		return repository.replayPostgresReplicationServingReceipt(ctx, ref, revision, loaded, request, at)
	}
	if len(cutover.Receipts) != 5 {
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	endpoint := cutover.Receipts[4].Proof
	probe := postgrescandidateaccess.ServingRequest{
		GrantRevision: request.GrantRevision,
		EndpointProof: endpoint,
		Observation:   request.Observation,
	}
	access, err := repository.readPostgresReplicationServingCredentials(ctx, ref, revision, loaded, probe, at)
	if err != nil {
		return zero, err
	}
	defer access.Clear()
	accessRevision, guards, err := repository.readPostgresReplicationServingAccessProof(
		ctx,
		ref,
		revision,
		loaded,
		access,
		probe,
	)
	if err != nil {
		return zero, err
	}
	raw, err := environmentprojection.EncodeBackingPostgresRuntimeChangeServingWitness(loaded.view.Attempt.Attempt,
		request.GrantRevision, accessRevision, request.Observation)
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{Effect: access.Effect, Observed: access.Effect.Target,
		ObservedEndpointEpoch: access.Effect.EndpointEpoch, Proof: evidence(raw, access.Effect.Plan)}
	prepared, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: request.GrantRevision},
		at,
		change.VerifyServing,
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	key := postgresReplicationVerifiedServingKey(ref.WorkID)
	joined, err := workqueue.JoinChanges(prepared.Change, workqueue.Change{
		Conditions: append(guards, keyvalue.Condition{Key: key}),
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
	})
	if err != nil ||
		len(joined.Conditions)+len(joined.Mutations) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	prepared.Change = joined
	return PreparedPostgresServingReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func (repository *Repository) replayPostgresReplicationServingReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	request PostgresServingRequest,
	at time.Time,
) (PreparedPostgresServingReceipt, error) {
	var zero PreparedPostgresServingReceipt
	receipt := loaded.state.Cutover.Receipts[5]
	saved, recorded, guards, err := readPostgresRestoreEvidence[storedPostgresReplicationServing](
		ctx,
		repository,
		ref,
		revision,
		receipt,
		postgresReplicationVerifiedServingKey(ref.WorkID),
		postgresReplicationVerifiedServingKind,
	)
	if err != nil {
		return zero, err
	}
	if saved.Attempt != ref || saved.Request != request || receipt.Effect.Step != change.VerifyServing ||
		saved.AccessProofRevision >= recorded {
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	prepared, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: request.GrantRevision},
		at,
		change.VerifyServing,
	)
	if err != nil {
		return zero, err
	}
	if prepared.ReplayRevision != recorded || len(prepared.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	prepared.Change.Conditions, err = JoinPostgresCredentialReadConditions(prepared.Change.Conditions, guards)
	return PreparedPostgresServingReceipt{PreparedReceipt: prepared, Receipt: receipt}, err
}

func (repository *Repository) readPostgresReplicationServingAccessProof(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	access PostgresCandidateAccess,
	probe postgrescandidateaccess.ServingRequest,
) (int64, []keyvalue.Condition, error) {
	key := postgresServingAccessProofKey(ref.WorkID)
	if len(access.Consumers) == 0 {
		guards, err := JoinPostgresCredentialReadConditions(access.Conditions, []keyvalue.Condition{{Key: key}})
		return 0, guards, err
	}
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	proof, err := readCandidateCheckpoint[storedPostgresServingAccessProof](rows[0], key, probe.GrantRevision, revision)
	if err != nil {
		return 0, nil, err
	}
	count := 0
	for _, credential := range access.Credentials {
		count += 1 + len(credential.Grants)
	}
	matrix := workexecution.Input{ID: proof.Review.ID, SHA256: proof.ChecksSHA256}
	process, err := postgresServingProcessDigest(probe.Observation)
	if err != nil || count == 0 || count != proof.CheckCount || proof.Review.ID != loaded.state.Cutover.Plan.ID ||
		proof.Review.Validate() != nil || matrix.Validate() != nil || proof.EndpointProof != probe.EndpointProof ||
		proof.Replacement != (postgrescandidateaccess.ServingReplacement{}) || proof.ProcessSHA256 != process ||
		proof.ObservedAt.Before(
			probe.Observation.PostmasterStartedAt,
		) || proof.ObservedAt.After(probe.Observation.ObservedAt) {
		return 0, nil, invalidPostgresReplicationConsumerAccess()
	}
	guards, err := JoinPostgresCredentialReadConditions(
		access.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: rows[0].ModRevision}},
	)
	return rows[0].ModRevision, guards, err
}
