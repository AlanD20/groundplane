package backingchange

import (
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const interruptedReplicationServingProbeKind = "postgres-replication-interrupted-serving-probe"

type interruptedReplicationServingProbe struct {
	Forward        AttemptRef                                    `json:"forward"`
	Actor          workexecution.Identity                        `json:"actor"`
	GrantRevision  int64                                         `json:"grant_revision"`
	SwitchRevision int64                                         `json:"switch_revision"`
	Endpoint       workexecution.Input                           `json:"endpoint"`
	Consumers      workexecution.Input                           `json:"consumers"`
	Candidate      executionplan.StartedBackingPostgresCandidate `json:"candidate"`
	AccessRequired bool                                          `json:"access_required"`
	RecordedAt     time.Time                                     `json:"recorded_at"`
	ExpiresAt      time.Time                                     `json:"expires_at"`
}

func postgresReplicationServingProbeKey(workID string, generation uint64, afterAccess bool) string {
	key := StateKey(workID) + "/postgres-replication-serving-probe/" + strconv.FormatUint(generation, 10)
	if afterAccess {
		return key + "/after-access"
	}
	return key
}

func (basis interruptedReplicationServingBasis) probe(
	ref AttemptRef,
	actor workexecution.Identity,
	final bool,
) interruptedReplicationServingProbe {
	return interruptedReplicationServingProbe{Forward: ref, Actor: actor, GrantRevision: basis.GrantRevision,
		SwitchRevision: basis.Endpoint.SwitchRevision, Endpoint: basis.Endpoint.Switch.Proof, Consumers: basis.loaded.state.Plan.Consumers,
		Candidate: basis.Candidate, AccessRequired: len(basis.consumers) > 0 && !final}
}

func (repository *Repository) AdmitInterruptedPostgresReplicationVerifyServing(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	switchRevision int64,
	at time.Time,
) (InterruptedPostgresReplicationVerifyServing, error) {
	var zero InterruptedPostgresReplicationVerifyServing
	if len(session) == 0 {
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	basis, err := repository.readInterruptedReplicationServingBasis(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if basis.Endpoint.SwitchRevision != switchRevision {
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	if basis.GrantRevision == 0 {
		granted, err := repository.commitInterruptedReplicationServingGrant(ctx, ref, basis, session, at)
		if err != nil {
			return zero, err
		}
		revision = granted
		basis, err = repository.readInterruptedReplicationServingBasis(ctx, ref, revision, actor, at)
		if err != nil {
			return zero, err
		}
		if basis.GrantRevision != granted || basis.Endpoint.SwitchRevision != switchRevision {
			return zero, invalidPostgresReplicationServingEndpoint()
		}
	}
	token, err := repository.admitInterruptedReplicationServingProbe(ctx, ref, basis, actor, session, at)
	if err != nil {
		return zero, err
	}
	scope, err := repository.ReadInterruptedPostgresReplicationVerifyServingForRequest(ctx, ref,
		max(revision, token.AuthorizationRevision), actor, token, at)
	if err != nil {
		return zero, err
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions, session)
	if err != nil {
		return zero, err
	}
	if err := repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
		return zero, err
	}
	return scope, nil
}

func (repository *Repository) commitInterruptedReplicationServingGrant(ctx context.Context, ref AttemptRef,
	basis interruptedReplicationServingBasis, session []keyvalue.Condition, at time.Time,
) (int64, error) {
	effect, loaded := *basis.cutover.Pending, basis.loaded
	raw, err := encode(grantKind, storedGrant{Attempt: ref, Effect: effect})
	if err != nil {
		return 0, err
	}
	defer clear(raw)
	loaded.state.Cutover = basis.cutover
	transaction, err := loaded.prepareTransition(effect, GrantKey(ref.WorkID, 6), raw, 11, at, loaded.guards(ref))
	if err != nil {
		return 0, err
	}
	return repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		transaction,
		basis.Conditions,
		session,
		basis.Endpoint.SwitchRevision,
	)
}

func (repository *Repository) admitInterruptedReplicationServingProbe(ctx context.Context, ref AttemptRef,
	basis interruptedReplicationServingBasis, actor workexecution.Identity, session []keyvalue.Condition, at time.Time,
) (postgrescandidateaccess.ServingReplacement, error) {
	var zero postgrescandidateaccess.ServingReplacement
	revision := basis.loaded.view.Work.ReadRevision
	afterAccess := basis.proofRevision > 0
	expected := basis.probe(ref, actor, afterAccess)
	key := postgresReplicationServingProbeKey(ref.WorkID, actor.Generation, afterAccess)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	mod := rollbackOptionalRevision(rows[0])
	if mod != 0 {
		retained, err := openInterruptedReplicationServingProbe(rows[0], key, revision, expected)
		if err != nil || at.Before(retained.RecordedAt) {
			return zero, invalidPostgresReplicationServingEndpoint()
		}
		if at.Before(retained.ExpiresAt) {
			return postgrescandidateaccess.ServingReplacement{
				Identity:              actor,
				AuthorizationRevision: mod,
				ExpiresAt:             retained.ExpiresAt,
			}, nil
		}
	}
	expected.RecordedAt, expected.ExpiresAt = at, at.Add(interruptedPostgresServingProbeTTL)
	if basis.GrantRevision <= 0 || !recordcodec.IsCanonicalUTC(at) || at.Before(basis.GrantRecordedAt) {
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	raw, err := encode(interruptedReplicationServingProbeKind, expected)
	if err != nil {
		return zero, err
	}
	transaction := workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: mod}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}
	admitted, err := repository.commitRecoveredPostgresEndpointTransition(ctx, transaction, basis.Conditions, session,
		max(basis.GrantRevision, mod))
	if err != nil {
		return zero, err
	}
	return postgrescandidateaccess.ServingReplacement{
		Identity:              actor,
		AuthorizationRevision: admitted,
		ExpiresAt:             expected.ExpiresAt,
	}, nil
}

func openInterruptedReplicationServingProbe(row *keyvalue.KeyValue, key string, revision int64,
	expected interruptedReplicationServingProbe,
) (interruptedReplicationServingProbe, error) {
	saved, err := decode[interruptedReplicationServingProbe](interruptedReplicationServingProbeKind, row, key, revision)
	if err != nil || row.ModRevision <= expected.GrantRevision || !recordcodec.IsCanonicalUTC(saved.RecordedAt) ||
		!recordcodec.IsCanonicalUTC(
			saved.ExpiresAt,
		) || saved.ExpiresAt.Sub(saved.RecordedAt) != interruptedPostgresServingProbeTTL {
		return interruptedReplicationServingProbe{}, invalidPostgresReplicationServingEndpoint()
	}
	expected.RecordedAt, expected.ExpiresAt = saved.RecordedAt, saved.ExpiresAt
	if saved != expected {
		return interruptedReplicationServingProbe{}, invalidPostgresReplicationServingEndpoint()
	}
	return saved, nil
}
