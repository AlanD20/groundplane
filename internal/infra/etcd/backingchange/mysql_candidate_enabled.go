package backingchange

import (
	"context"
	"encoding/hex"
	"net/netip"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const mysqlCandidateEnabledKind = "backing-change-mysql-candidate-enabled"

// MySQLStartedCandidateObservation carries process and endpoint identity.
// The prepared observation binds the approved image, configuration and data
// generation through its dormant candidate and adopted storage.
type MySQLStartedCandidateObservation struct {
	Prepared   executionplan.MySQLFinalDataObservation `json:"prepared"`
	StartedAt  time.Time                               `json:"started_at"`
	Network    string                                  `json:"network"`
	EndpointID string                                  `json:"endpoint_id"`
	Address    string                                  `json:"address"`
}

func (observation MySQLStartedCandidateObservation) validate() error {
	selected, err := networkname.New(strings.TrimPrefix(observation.Network, "gp_net_"))
	address, addressErr := netip.ParseAddr(observation.Address)
	endpoint, endpointErr := hex.DecodeString(observation.EndpointID)
	if observation.Prepared.Validate() != nil || observation.StartedAt.IsZero() ||
		err != nil || selected != observation.Network || addressErr != nil || !address.Is4() || !address.IsGlobalUnicast() ||
		address.String() != observation.Address || endpointErr != nil || len(endpoint) != 32 || hex.EncodeToString(endpoint) != observation.EndpointID {
		return invalidMySQLCandidateEnabled()
	}
	return nil
}

type MySQLCandidateEnabledRequest struct {
	Grant            change.Effect                    `json:"grant"`
	GrantRevision    int64                            `json:"grant_revision"`
	DispatchRevision int64                            `json:"dispatch_revision"`
	ObservedAt       time.Time                        `json:"observed_at"`
	Started          MySQLStartedCandidateObservation `json:"started"`
}

type PreparedMySQLCandidateEnabled struct {
	PreparedReceipt
	Receipt change.Receipt
}

type MySQLCandidateEnabledEvidence struct {
	Receipt    change.Receipt
	Request    MySQLCandidateEnabledRequest
	Revision   int64
	Conditions []keyvalue.Condition
	Recovery   []byte
}

type storedMySQLCandidateEnabled struct {
	Attempt        AttemptRef                   `json:"attempt"`
	Request        MySQLCandidateEnabledRequest `json:"request"`
	FinalDataProof workexecution.Input          `json:"final_data_proof"`
	GrantAt        time.Time                    `json:"grant_at"`
	Process        [16]byte                     `json:"process"`
	Recovery       []byte                       `json:"recovery,omitempty"`
}

func mysqlCandidateEnabledKey(workID string) string {
	return StateKey(workID) + "/mysql-enable/observed"
}

// PrepareMySQLCandidateEnabled commits the exact running observation with the
// native EnableCandidate receipt. The caller supplies live session guards.
// This receipt establishes the Docker endpoint, and grants no serving status.
func (repository *Repository) PrepareMySQLCandidateEnabled(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLCandidateEnabledRequest, at time.Time,
) (PreparedMySQLCandidateEnabled, error) {
	var zero PreparedMySQLCandidateEnabled
	request.Started.StartedAt, request.ObservedAt = request.Started.StartedAt.UTC(), request.ObservedAt.UTC()
	if err := validateMySQLCandidateEnabledRequest(request); err != nil {
		return zero, err
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) < 3 ||
		request.Grant.After != cutover.Receipts[2].Proof || request.ObservedAt.After(at) ||
		!request.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, invalidMySQLCandidateEnabled()
	}
	if len(cutover.Receipts) > 3 {
		return repository.replayMySQLCandidateEnabled(ctx, ref, revision, request, loaded, at)
	}
	authority, err := repository.loadMySQLCandidateStart(ctx, ref, revision, request.GrantRevision, at)
	if err != nil {
		return zero, err
	}
	if request.Grant != authority.grant.Effect || request.Started.Prepared != authority.verified.Observation {
		return zero, invalidMySQLCandidateEnabled()
	}
	_, prior, err := authority.grant.Inputs.validate(plan, ref.Executor.HostID)
	if err != nil {
		return zero, err
	}
	if err := validateMySQLStartedNetwork(request.Started, prior); err != nil {
		return zero, err
	}
	record := storedMySQLCandidateEnabled{Attempt: ref, Request: request, FinalDataProof: authority.final.Proof,
		GrantAt: authority.grantedAt, Process: authority.process}
	dispatch, err := repository.readMySQLStartedDispatch(ctx, ref, revision, record)
	if err != nil {
		return zero, err
	}
	return repository.prepareMySQLCandidateEnabledWitness(ctx, ref, revision, at, authority.grant, record, dispatch)
}

func validateMySQLCandidateEnabledRequest(request MySQLCandidateEnabledRequest) error {
	generation, err := request.Started.Prepared.Candidate.Generation()
	if err != nil || request.Started.validate() != nil || request.GrantRevision <= 0 ||
		request.DispatchRevision <= request.GrantRevision || request.ObservedAt.IsZero() || request.Started.StartedAt.After(request.ObservedAt) ||
		request.Grant.Step != change.EnableCandidate || request.Grant.Sequence != 4 || request.Grant.Plan.Validate() != nil ||
		request.Grant.After.Validate() != nil || request.Grant.Target != generation || request.Grant.EndpointEpoch != 0 ||
		request.Grant.CandidateInput != (workexecution.Input{}) || request.Grant.FinalCommit != (workexecution.Input{}) {
		return invalidMySQLCandidateEnabled()
	}
	return nil
}

func validateMySQLStartedNetwork(
	started MySQLStartedCandidateObservation,
	prior executionplan.BackingInstancePriorProof,
) error {
	var networkID, dockerID string
	switch {
	case prior.Runtime != nil && prior.Absence == nil && prior.Runtime.Target.Engine == change.MySQL:
		networkID = prior.Runtime.ConsumerNetworkID
	case prior.Absence != nil && prior.Runtime == nil:
		networkID, dockerID = prior.Absence.ConsumerNetworkID, prior.Absence.ConsumerDockerID
	default:
		return invalidMySQLCandidateEnabled()
	}
	name, err := networkname.New(networkID)
	if err != nil || name != started.Network || dockerID != "" && dockerID != started.Prepared.ConsumerDockerID {
		return invalidMySQLCandidateEnabled()
	}
	return nil
}

func (repository *Repository) readMySQLStartedDispatch(ctx context.Context, ref AttemptRef, revision int64,
	record storedMySQLCandidateEnabled,
) (keyvalue.Condition, error) {
	key := mysqlCandidateStartKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(values)
	request := record.Request
	saved, err := decode[MySQLCandidateStartAdmission](mysqlCandidateStartKind, values[0], key, revision)
	expected := MySQLCandidateStartRequest{Grant: request.Grant, GrantRevision: request.GrantRevision,
		FinalDataProof: record.FinalDataProof, Candidate: request.Started.Prepared}
	if err != nil || values[0].Version != 1 || values[0].ModRevision != request.DispatchRevision ||
		saved.Attempt != ref || saved.Request != expected || saved.Process != record.Process || record.Process == ([16]byte{}) ||
		record.GrantAt.IsZero() || saved.AdmittedAt.Before(record.GrantAt) || saved.AdmittedAt.After(request.Started.StartedAt) {
		return keyvalue.Condition{}, invalidMySQLCandidateEnabled()
	}
	return keyvalue.Condition{Key: key, ModRevision: request.DispatchRevision}, nil
}

func (repository *Repository) prepareMySQLCandidateEnabledWitness(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	at time.Time,
	grant PreparedInstanceGrant,
	record storedMySQLCandidateEnabled,
	dispatch keyvalue.Condition,
) (PreparedMySQLCandidateEnabled, error) {
	var zero PreparedMySQLCandidateEnabled
	raw, err := encode(mysqlCandidateEnabledKind, record)
	if err != nil {
		return zero, err
	}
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
		return zero, err
	}
	key := mysqlCandidateEnabledKey(ref.WorkID)
	witness := workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}, dispatch},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}
	joined, err := workqueue.JoinChanges(prepared.Change, grant.Change, witness)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return PreparedMySQLCandidateEnabled{PreparedReceipt: prepared, Receipt: receipt}, nil
}

// ReadMySQLCandidateEnabled reopens the exact observation and dispatch for the
// next protected stage. Its conditions must remain live when the caller uses it.
func (repository *Repository) ReadMySQLCandidateEnabled(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (MySQLCandidateEnabledEvidence, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return MySQLCandidateEnabledEvidence{}, err
	}
	return repository.readMySQLCandidateEnabled(ctx, ref, revision, loaded)
}

func (repository *Repository) readMySQLCandidateEnabled(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot,
) (MySQLCandidateEnabledEvidence, error) {
	var zero MySQLCandidateEnabledEvidence
	cutover := loaded.state.Cutover
	if loaded.state.Plan.Mode != change.Direct || loaded.state.Plan.Operation != change.RestoreInstance ||
		len(cutover.Receipts) < 4 ||
		!loaded.view.CurrentExecutor ||
		!loaded.view.ActiveAttempt {
		return zero, invalidMySQLCandidateEnabled()
	}
	historical, processID, err := repository.readMySQLHistoricalCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	process, processGuard, err := repository.readMySQLCurrentStartProcess(
		ctx,
		ref,
		revision,
		loaded.view.ExecutorRevision,
	)
	if err != nil || process != processID {
		return zero, invalidMySQLCandidateEnabled()
	}
	saved := historical.Request
	access, err := repository.readMySQLCommittedCandidateAccessFromSnapshot(ctx, ref, loaded, saved.ObservedAt)
	if err != nil || access.Proof != nil && access.Dormant != saved.Started.Prepared.Candidate {
		return zero, invalidMySQLCandidateEnabled()
	}
	historical.Conditions, err = JoinPostgresCredentialReadConditions(loaded.guards(ref),
		append(historical.Conditions, processGuard), access.Conditions)
	return historical, err
}

func (repository *Repository) readMySQLHistoricalCandidateEnabled(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot,
) (MySQLCandidateEnabledEvidence, [16]byte, error) {
	var zero MySQLCandidateEnabledEvidence
	cutover := loaded.state.Cutover
	receipt := cutover.Receipts[3]
	saved, savedRevision, guards, err := readMySQLCommittedReceipt[storedMySQLCandidateEnabled](
		ctx,
		repository,
		ref,
		revision,
		receipt,
		mysqlCandidateEnabledKey(ref.WorkID),
		mysqlCandidateEnabledKind,
	)
	if err != nil {
		return zero, [16]byte{}, err
	}
	if saved.Attempt != ref || saved.Request.Grant != receipt.Effect ||
		saved.Request.GrantRevision != guards[2].ModRevision ||
		saved.FinalDataProof != cutover.Receipts[2].Proof ||
		saved.Request.Grant.After != saved.FinalDataProof ||
		savedRevision <= saved.Request.DispatchRevision ||
		saved.Process == ([16]byte{}) ||
		validateMySQLCandidateEnabledRequest(saved.Request) != nil {
		return zero, [16]byte{}, invalidMySQLCandidateEnabled()
	}
	if len(saved.Recovery) != 0 {
		if _, err := openRetainedMySQLStartReadback(loaded.view.Attempt.Attempt, saved.Request, saved.Recovery, savedRevision); err != nil {
			return zero, [16]byte{}, err
		}
	}
	dispatch, err := repository.readMySQLStartedDispatch(ctx, ref, revision, saved)
	if err != nil {
		return zero, [16]byte{}, err
	}
	return MySQLCandidateEnabledEvidence{
		Receipt:    receipt,
		Request:    saved.Request,
		Revision:   savedRevision,
		Recovery:   saved.Recovery,
		Conditions: append(guards, dispatch),
	}, saved.Process, nil
}

func (repository *Repository) replayMySQLCandidateEnabled(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLCandidateEnabledRequest, loaded snapshot, at time.Time,
) (PreparedMySQLCandidateEnabled, error) {
	var zero PreparedMySQLCandidateEnabled
	saved, err := repository.readMySQLCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if saved.Request != request {
		return zero, invalidMySQLCandidateEnabled()
	}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: saved.Receipt, GrantRevision: request.GrantRevision},
		at,
	)
	if err != nil {
		return zero, err
	}
	if prepared.ReplayRevision != saved.Revision || len(prepared.Change.Mutations) != 0 {
		return zero, invalidMySQLCandidateEnabled()
	}
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, saved.Conditions)
	if err != nil {
		return zero, err
	}
	return PreparedMySQLCandidateEnabled{PreparedReceipt: prepared, Receipt: saved.Receipt}, nil
}

func invalidMySQLCandidateEnabled() error {
	return conflict(
		"MySQL running observation must match the exact admitted start, adopted candidate and approved endpoint",
	)
}
