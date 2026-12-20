package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

const postgresEndpointObservedKind = "backing-change-postgres-endpoint-observed"

type PostgresEndpointObservedRequest struct {
	GrantRevision int64                                         `json:"grant_revision"`
	ObservedAt    time.Time                                     `json:"observed_at"`
	Started       executionplan.StartedBackingPostgresCandidate `json:"started"`
}

type PreparedPostgresEndpointObserved struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedPostgresEndpointObserved struct {
	Attempt      AttemptRef                      `json:"attempt"`
	Request      PostgresEndpointObservedRequest `json:"request"`
	EnabledProof workexecution.Input             `json:"enabled_proof"`
}

func postgresEndpointObservedKey(workID string) string {
	return StateKey(workID) + "/postgres-endpoint"
}

// PreparePostgresEndpointObserved records a fresh Direct attachment after the
// accounted start. Direct mode uses the stable consumer alias. This effect
// authorizes no proxy update and attests no PostgreSQL protocol readiness.
func (repository *Repository) PreparePostgresEndpointObserved(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresEndpointObservedRequest, at time.Time,
) (PreparedPostgresEndpointObserved, error) {
	var zero PreparedPostgresEndpointObserved
	request.Started.StartedAt, request.ObservedAt = request.Started.StartedAt.UTC(), request.ObservedAt.UTC()
	if request.GrantRevision <= 0 || request.ObservedAt.IsZero() || request.Started.Validate() != nil ||
		request.Started.StartedAt.After(request.ObservedAt) {
		return zero, conflict("PostgreSQL Direct endpoint requires its exact grant and fresh running attachment")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || !plan.Operation.ReplacesFromRecoveryPoint() || len(cutover.Receipts) < 4 ||
		cutover.Receipts[3].Effect.Step != change.EnableCandidate {
		return zero, conflict("PostgreSQL Direct endpoint requires its accepted candidate start observation")
	}
	enabled := cutover.Receipts[3]
	record := storedPostgresEndpointObserved{Attempt: ref, Request: request, EnabledProof: enabled.Proof}
	key := postgresEndpointObservedKey(ref.WorkID)
	if len(cutover.Receipts) > 4 {
		receipt := cutover.Receipts[4]
		saved, recorded, guards, err := readPostgresRestoreEvidence[storedPostgresEndpointObserved](
			ctx,
			repository,
			ref,
			revision,
			receipt,
			key,
			postgresEndpointObservedKind,
		)
		if err != nil {
			return zero, err
		}
		if saved != record || receipt.Effect.Step != change.SwitchEndpoint {
			return zero, conflict("PostgreSQL attachment observation differs from its first accepted endpoint receipt")
		}
		prepared, err := repository.replayPostgresObservedReceipt(
			ctx,
			ref,
			revision,
			request.GrantRevision,
			recorded,
			at,
			receipt,
			guards,
		)
		if err != nil {
			return zero, err
		}
		return PreparedPostgresEndpointObserved{PreparedReceipt: prepared, Receipt: receipt}, nil
	}
	grant, err := repository.preparePostgresObservationGrant(
		ctx,
		ref,
		revision,
		loaded,
		change.SwitchEndpoint,
		request.GrantRevision,
		request.ObservedAt,
		at,
	)
	if err != nil {
		return zero, err
	}
	started, guards, err := repository.readPostgresStartedProof(ctx, ref, revision, enabled)
	if err != nil {
		return zero, err
	}
	if started != request.Started || grant.Effect.After != enabled.Proof || grant.Effect.Target != enabled.Observed ||
		grant.Effect.EndpointEpoch != 0 {
		return zero, conflict("PostgreSQL Direct endpoint attachment does not belong to the exact observed start")
	}
	raw, err := encode(postgresEndpointObservedKind, record)
	if err != nil {
		return zero, err
	}
	prepared, receipt, err := repository.preparePostgresObservedReceipt(ctx, ref, revision, at, grant, key, raw, guards)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresEndpointObserved{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func (repository *Repository) readPostgresStartedProof(ctx context.Context, ref AttemptRef, revision int64,
	enabled change.Receipt,
) (executionplan.StartedBackingPostgresCandidate, []keyvalue.Condition, error) {
	request, guards, err := repository.readPostgresStartedObservation(ctx, ref, revision, enabled)
	if err != nil {
		return executionplan.StartedBackingPostgresCandidate{}, nil, err
	}
	return request.Started, guards, nil
}

// ReadVerifiedPostgresEndpoint recovers the exact process and attachment that
// serving verification must observe. The caller must commit with these guards
// alongside the serving checkpoint and its other publication authority.
func (repository *Repository) ReadVerifiedPostgresEndpoint(ctx context.Context, ref AttemptRef, revision int64) (
	executionplan.StartedBackingPostgresCandidate, []keyvalue.Condition, error,
) {
	var zero executionplan.StartedBackingPostgresCandidate
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, nil, err
	}
	plan, receipts := loaded.state.Plan, loaded.state.Cutover.Receipts
	if plan.Mode == change.Managed {
		started, guards, err := repository.readManagedPostgresServingEndpoint(ctx, ref, revision, loaded)
		if err != nil {
			return zero, nil, err
		}
		guards, err = JoinPostgresCredentialReadConditions(loaded.guards(ref), guards)
		return started, guards, err
	}
	if plan.Mode != change.Direct || !plan.Operation.ReplacesFromRecoveryPoint() || len(receipts) < 5 ||
		receipts[4].Effect.Step != change.SwitchEndpoint {
		return zero, nil, conflict("PostgreSQL serving proof requires an accepted Direct endpoint observation")
	}
	endpoint, _, endpointGuards, err := readPostgresRestoreEvidence[storedPostgresEndpointObserved](
		ctx,
		repository,
		ref,
		revision,
		receipts[4],
		postgresEndpointObservedKey(ref.WorkID),
		postgresEndpointObservedKind,
	)
	if err != nil {
		return zero, nil, err
	}
	started, startGuards, err := repository.readPostgresStartedProof(ctx, ref, revision, receipts[3])
	if err != nil {
		return zero, nil, err
	}
	if endpoint.Attempt != ref || endpoint.Request.Started != started || endpoint.EnabledProof != receipts[3].Proof ||
		endpoint.EnabledProof != receipts[4].Effect.After {
		return zero, nil, conflict("PostgreSQL Direct endpoint differs from the accepted start proof")
	}
	guards := append(loaded.guards(ref), endpointGuards...)
	return started, append(guards, startGuards...), nil
}
