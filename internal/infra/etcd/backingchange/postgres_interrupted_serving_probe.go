package backingchange

import (
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	interruptedPostgresServingProbeKind = "postgres-interrupted-serving-probe"
	interruptedPostgresServingProbeTTL  = 2 * time.Minute
)

type interruptedPostgresServingProbe struct {
	Forward          AttemptRef                                    `json:"forward"`
	Replacement      workexecution.Identity                        `json:"replacement"`
	GrantRevision    int64                                         `json:"grant_revision"`
	DispatchRevision int64                                         `json:"dispatch_revision"`
	Candidate        executionplan.StartedBackingPostgresCandidate `json:"candidate"`
	Endpoint         workexecution.Input                           `json:"endpoint"`
	Review           workexecution.Input                           `json:"review"`
	RecordedAt       time.Time                                     `json:"recorded_at"`
	ExpiresAt        time.Time                                     `json:"expires_at"`
}

type PreparedInterruptedPostgresServingProbe struct {
	Change         workqueue.Change
	ExpiresAt      time.Time
	ReplayRevision int64
}

// ReadInterruptedPostgresServingProbe verifies an already committed probe
// authorization before delivering its assigned read-only inspection.
func (repository *Repository) ReadInterruptedPostgresServingProbe(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, authorizationRevision int64, at time.Time,
) (InterruptedPostgresServingInspection, time.Time, error) {
	var zero InterruptedPostgresServingInspection
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, time.Time{}, err
	}
	scope, expected, guards, err := repository.interruptedPostgresServingProbeScope(
		ctx,
		ref,
		loaded,
		replacement,
		false,
	)
	if err != nil {
		return zero, time.Time{}, err
	}
	key := interruptedPostgresServingProbeKey(ref.WorkID, replacement.Generation)
	rows, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, key)
	if err != nil {
		clearInterruptedPostgresServingInputs(scope.Inputs)
		return zero, time.Time{}, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := openInterruptedPostgresServingProbe(rows[0], key, loaded.view.Work.ReadRevision, expected, at)
	if err != nil || rows[0].ModRevision != authorizationRevision {
		clearInterruptedPostgresServingInputs(scope.Inputs)
		return zero, time.Time{}, conflict("interrupted PostgreSQL inspection lacks its exact probe authorization")
	}
	scope.Conditions = append(guards, keyvalue.Condition{Key: key, ModRevision: authorizationRevision})
	return scope, saved.ExpiresAt, nil
}

func interruptedPostgresServingProbeKey(workID string, generation uint64) string {
	return StateKey(workID) + "/postgres-serving-probe/" + strconv.FormatUint(generation, 10)
}

// PrepareInterruptedPostgresServingProbe binds a single short credential check
// to an authenticated replacement and the already committed VerifyServing
// grant. No start, fence, endpoint mutation, or password is included.
func (repository *Repository) PrepareInterruptedPostgresServingProbe(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedInterruptedPostgresServingProbe, error) {
	var zero PreparedInterruptedPostgresServingProbe
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	scope, expected, guards, err := repository.interruptedPostgresServingProbeScope(
		ctx,
		ref,
		loaded,
		replacement,
		false,
	)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	key := interruptedPostgresServingProbeKey(ref.WorkID, replacement.Generation)
	rows, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	condition := keyvalue.Condition{Key: key}
	if rows[0] != nil {
		saved, err := decodeInterruptedPostgresServingProbe(rows[0], key, loaded.view.Work.ReadRevision, expected)
		if err != nil {
			return zero, err
		}
		condition.ModRevision = rows[0].ModRevision
		if at.Before(saved.RecordedAt) {
			return zero, conflict("interrupted PostgreSQL credential probe clock moved backwards")
		}
		if at.Before(saved.ExpiresAt) {
			return PreparedInterruptedPostgresServingProbe{
				Change:         workqueue.Change{Conditions: append(guards, condition)},
				ExpiresAt:      saved.ExpiresAt,
				ReplayRevision: rows[0].ModRevision,
			}, nil
		}
	}
	expected.RecordedAt, expected.ExpiresAt = at.UTC(), at.UTC().Add(interruptedPostgresServingProbeTTL)
	if !recordcodec.IsCanonicalUTC(expected.RecordedAt) || at.Before(loaded.view.Checkpoint.Record.RecordedAt) {
		return zero, conflict("interrupted PostgreSQL credential probe predates the serving grant")
	}
	raw, err := encode(interruptedPostgresServingProbeKind, expected)
	if err != nil {
		return zero, err
	}
	return PreparedInterruptedPostgresServingProbe{Change: workqueue.Change{
		Conditions: append(guards, condition),
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
	}, ExpiresAt: expected.ExpiresAt}, nil
}

// PrepareInterruptedPostgresServingCredentials permits only the credentials
// in the original reviewed closure. The caller must additionally confirm the
// authenticated session compares immediately before sending protected data.
func (repository *Repository) PrepareInterruptedPostgresServingCredentials(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request postgrescandidateaccess.ServingRequest,
	replacement workexecution.Identity,
	at time.Time,
) (PostgresServingCredentialAuthority, error) {
	return repository.prepareInterruptedPostgresServingCredentials(ctx, ref, revision, request, replacement, at, false)
}

func (repository *Repository) prepareInterruptedPostgresServingCredentials(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request postgrescandidateaccess.ServingRequest,
	replacement workexecution.Identity,
	at time.Time,
	allowCommittedProof bool,
) (PostgresServingCredentialAuthority, error) {
	var zero PostgresServingCredentialAuthority
	if request.Validate() != nil || request.Replacement.Identity != replacement {
		return zero, conflict("interrupted PostgreSQL credentials require their authenticated replacement")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.state.Plan.Operation == change.ChangeRuntime {
		return repository.prepareInterruptedReplicationServingCredentials(
			ctx,
			ref,
			revision,
			request,
			replacement,
			at,
			allowCommittedProof,
		)
	}
	scope, expected, guards, err := repository.interruptedPostgresServingProbeScope(
		ctx,
		ref,
		loaded,
		replacement,
		allowCommittedProof,
	)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	if request.GrantRevision != expected.GrantRevision || request.EndpointProof != expected.Endpoint ||
		request.Observation.Candidate != expected.Candidate || request.Observation.ObservedAt.After(at) {
		return zero, conflict("interrupted PostgreSQL credentials differ from their exact serving endpoint")
	}
	key := interruptedPostgresServingProbeKey(ref.WorkID, replacement.Generation)
	rows, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := openInterruptedPostgresServingProbe(rows[0], key, loaded.view.Work.ReadRevision, expected, at)
	if err != nil || request.Replacement.AuthorizationRevision != rows[0].ModRevision ||
		!request.Replacement.ExpiresAt.Equal(
			saved.ExpiresAt,
		) || request.Observation.ObservedAt.Before(saved.RecordedAt) {
		return zero, conflict("interrupted PostgreSQL credentials lack their current protected probe authorization")
	}
	guards = append(guards, keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision})
	return repository.readPostgresServingCredentialAuthority(ctx, ref, loaded, scope.Inputs, request, guards)
}

func (repository *Repository) interruptedPostgresServingProbeScope(ctx context.Context, ref AttemptRef, loaded snapshot,
	replacement workexecution.Identity, allowCommittedProof bool,
) (InterruptedPostgresServingInspection, interruptedPostgresServingProbe, []keyvalue.Condition, error) {
	var noScope InterruptedPostgresServingInspection
	var noProbe interruptedPostgresServingProbe
	scope, err := repository.readInterruptedPostgresServingScope(ctx, ref, loaded, replacement)
	if err != nil {
		return noScope, noProbe, nil, err
	}
	if scope.GrantRevision <= 0 || len(scope.Inputs.Access) == 0 || loaded.view.Checkpoint.Record == nil ||
		loaded.view.Checkpoint.Record.Sequence != 11 {
		clearInterruptedPostgresServingInputs(scope.Inputs)
		return noScope, noProbe, nil, conflict(
			"interrupted PostgreSQL credentials require an active connected serving grant",
		)
	}
	proofKey := postgresServingAccessProofKey(ref.WorkID)
	revision := loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, proofKey)
	if err != nil {
		clearInterruptedPostgresServingInputs(scope.Inputs)
		return noScope, noProbe, nil, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil && !allowCommittedProof {
		clearInterruptedPostgresServingInputs(scope.Inputs)
		return noScope, noProbe, nil, conflict("interrupted PostgreSQL credentials were already verified")
	}
	endpoint := scope.Cutover.Receipts[4].Proof
	condition := keyvalue.Condition{Key: proofKey}
	if rows[0] != nil {
		condition.ModRevision = rows[0].ModRevision
	}
	credentialScope, err := repository.readPostgresServingCredentialAuthority(ctx, ref, loaded, scope.Inputs,
		postgrescandidateaccess.ServingRequest{}, scope.Conditions, []keyvalue.Condition{condition})
	if err != nil {
		clearInterruptedPostgresServingInputs(scope.Inputs)
		return noScope, noProbe, nil, err
	}
	defer credentialScope.Candidate.Access.Clear()
	probe := interruptedPostgresServingProbe{Forward: ref, Replacement: replacement,
		GrantRevision: scope.GrantRevision, DispatchRevision: scope.DispatchRevision, Candidate: scope.Candidate,
		Endpoint: endpoint, Review: credentialScope.Proof.Scope.Review}
	// Copy before clearing the protected credential selection.
	guards := append([]keyvalue.Condition(nil), credentialScope.Candidate.Access.Conditions...)
	return scope, probe, guards, nil
}

func openInterruptedPostgresServingProbe(row *keyvalue.KeyValue, key string, revision int64,
	expected interruptedPostgresServingProbe, at time.Time,
) (interruptedPostgresServingProbe, error) {
	saved, err := decodeInterruptedPostgresServingProbe(row, key, revision, expected)
	if err != nil {
		return interruptedPostgresServingProbe{}, err
	}
	if at.Before(saved.RecordedAt) || !at.Before(saved.ExpiresAt) {
		return interruptedPostgresServingProbe{}, conflict(
			"interrupted PostgreSQL credential probe is expired or uncommitted",
		)
	}
	return saved, nil
}

func decodeInterruptedPostgresServingProbe(row *keyvalue.KeyValue, key string, revision int64,
	expected interruptedPostgresServingProbe,
) (interruptedPostgresServingProbe, error) {
	saved, err := decode[interruptedPostgresServingProbe](interruptedPostgresServingProbeKind, row, key, revision)
	if err != nil || row.Version <= 0 || row.ModRevision <= expected.GrantRevision ||
		!recordcodec.IsCanonicalUTC(saved.RecordedAt) || !recordcodec.IsCanonicalUTC(saved.ExpiresAt) ||
		saved.ExpiresAt.Sub(saved.RecordedAt) != interruptedPostgresServingProbeTTL {
		return interruptedPostgresServingProbe{}, conflict(
			"interrupted PostgreSQL credential probe lost its exact authorization window",
		)
	}
	expected.RecordedAt, expected.ExpiresAt = saved.RecordedAt, saved.ExpiresAt
	if saved != expected {
		return interruptedPostgresServingProbe{}, conflict(
			"interrupted PostgreSQL credential probe differs from its reviewed generation",
		)
	}
	return saved, nil
}
