package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const mysqlServingAccessKind = "backing-change-mysql-serving-access"

type storedMySQLServingAccess struct {
	Attempt           AttemptRef                `json:"attempt"`
	EndpointRevision  int64                     `json:"endpoint_revision"`
	CandidateAccess   int64                     `json:"candidate_access_revision"`
	Scope             MySQLVerifyServingRequest `json:"scope"`
	Review            workexecution.Input       `json:"review"`
	ConsumerCount     int                       `json:"consumer_count"`
	CredentialCount   int                       `json:"credential_count"`
	CertificateSHA256 [32]byte                  `json:"certificate_sha256"`
	RecordedAt        time.Time                 `json:"recorded_at"`
	LeaseRevision     int64                     `json:"lease_revision,omitempty"`
}

type PreparedMySQLServingAccess struct {
	MySQLInstanceAccess
	ProofRevision     int64
	Review            workexecution.Input
	VerifiedAt        time.Time
	CertificateSHA256 [32]byte
	basis             storedMySQLServingAccess
	proofKey          string
}

func mysqlServingAccessKey(workID string) string { return StateKey(workID) + "/mysql-serving-access" }

// PrepareMySQLServingAccess opens the reviewed cohort only on the exact
// running VerifyServing grant over the acknowledged Direct endpoint.
func (repository *Repository) PrepareMySQLServingAccess(
	ctx context.Context,
	ref AttemptRef,
	revision, endpointRevision int64,
	scope MySQLVerifyServingRequest,
	at time.Time,
) (PreparedMySQLServingAccess, error) {
	var zero PreparedMySQLServingAccess
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, pending := loaded.view, loaded.state.Cutover.Pending
	if !view.CurrentExecutor || !view.ActiveAttempt || view.Attempt.Attempt.StartedAt == nil || pending == nil ||
		*pending != scope.Grant || scope.GrantRevision != loaded.stateRevision || scope.AccessProofRevision != 0 ||
		view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 11 ||
		scope.ObservedAt.Before(view.Checkpoint.Record.RecordedAt) || !at.Before(view.Attempt.Attempt.Deadline) {
		return zero, invalidMySQLVerifyServing()
	}
	endpoint, err := repository.readMySQLDirectEndpoint(ctx, ref, revision, loaded)
	if err != nil || endpoint.Revision != endpointRevision {
		return zero, invalidMySQLVerifyServing()
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	access, err := repository.readMySQLServingAccess(ctx, ref, revision, loaded, endpoint, inputs, scope, at)
	if err != nil {
		return zero, err
	}
	access.Conditions, err = keyvalue.MergeExactGuards(access.Conditions, append(loaded.guards(ref), inputGuard))
	if err != nil {
		access.Clear()
		return zero, err
	}
	return access, nil
}

func (repository *Repository) readMySQLServingAccess(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	endpoint MySQLDirectEndpointEvidence,
	inputs InstanceInputs,
	scope MySQLVerifyServingRequest,
	at time.Time,
) (PreparedMySQLServingAccess, error) {
	var zero PreparedMySQLServingAccess
	plan := loaded.state.Plan
	if !validMySQLServingRequest(scope, plan, endpoint, loaded.view.Attempt.Attempt.Deadline, at) {
		return zero, invalidMySQLVerifyServing()
	}
	var candidateRevision int64
	var candidateGuards []keyvalue.Condition
	var certificate [32]byte
	if len(inputs.Access) != 0 {
		candidate, err := repository.ReadMySQLCommittedCandidateAccess(ctx, ref, revision, at)
		if err != nil {
			return zero, err
		}
		if candidate.Proof == nil || candidate.Revision <= 0 || candidate.Revision >= endpoint.Revision {
			return zero, invalidMySQLVerifyServing()
		}
		candidateRevision, candidateGuards = candidate.Revision, candidate.Conditions
		certificate = candidate.Proof.CertificateSHA256
	}
	reviewed, err := repository.readPostgresCandidateAccess(ctx, plan, inputs.Access, revision)
	if err != nil {
		return zero, err
	}
	access, err := repository.openMySQLServingAccessRecord(
		ctx,
		ref,
		revision,
		endpoint,
		scope,
		candidateRevision,
		certificate,
		reviewed,
		mysqlServingAccessKey(ref.WorkID),
		0,
		at,
	)
	if err == nil {
		access.Conditions, err = keyvalue.MergeExactGuards(access.Conditions, candidateGuards)
	}
	if err != nil {
		reviewed.Clear()
		return zero, err
	}
	return access, nil
}

func (repository *Repository) openMySQLServingAccessRecord(ctx context.Context, ref AttemptRef, revision int64,
	endpoint MySQLDirectEndpointEvidence, scope MySQLVerifyServingRequest, candidateRevision int64,
	certificate [32]byte, reviewed PostgresCandidateAccess, key string, leaseRevision int64, at time.Time,
) (PreparedMySQLServingAccess, error) {
	var zero PreparedMySQLServingAccess
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	guards, err := keyvalue.MergeExactGuards(
		reviewed.Conditions,
		append(endpoint.Conditions, keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(row)}),
	)
	if err != nil {
		return zero, err
	}
	scope.AccessProofRevision = 0
	basis := storedMySQLServingAccess{
		Attempt:           ref,
		EndpointRevision:  endpoint.Revision,
		CandidateAccess:   candidateRevision,
		Scope:             scope,
		ConsumerCount:     len(reviewed.Consumers),
		CredentialCount:   len(reviewed.Credentials),
		CertificateSHA256: certificate,
		LeaseRevision:     leaseRevision,
	}
	result := PreparedMySQLServingAccess{MySQLInstanceAccess: MySQLInstanceAccess{
		Consumers: reviewed.Consumers, Credentials: reviewed.Credentials, ConsumersRef: scope.Consumers, Conditions: guards,
	}, basis: basis, CertificateSHA256: certificate, proofKey: key}
	if row == nil {
		return result, nil
	}
	saved, err := decode[storedMySQLServingAccess](mysqlServingAccessKind, row, key, revision)
	expected := basis
	expected.Review, expected.RecordedAt, expected.Scope.ObservedAt = saved.Review, saved.RecordedAt, saved.Scope.ObservedAt
	if err != nil || row.Version != 1 || row.ModRevision <= max(scope.GrantRevision, leaseRevision) ||
		saved != expected ||
		!validMySQLServingAccessProof(saved, endpoint.Request.ObservedAt, at) {
		return zero, invalidMySQLVerifyServing()
	}
	result.ProofRevision, result.Review, result.VerifiedAt = row.ModRevision, saved.Review, saved.Scope.ObservedAt
	return result, nil
}

func (access PreparedMySQLServingAccess) PrepareProof(
	review workexecution.Input,
	at time.Time,
) (workqueue.Change, error) {
	record := access.basis
	record.Review, record.RecordedAt = review, at
	if access.ProofRevision != 0 || !validMySQLServingAccessProof(record, time.Time{}, at) {
		return workqueue.Change{}, invalidMySQLVerifyServing()
	}
	raw, err := encode(mysqlServingAccessKind, record)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := access.proofKey
	if key == "" {
		key = mysqlServingAccessKey(record.Attempt.WorkID)
	}
	return workqueue.Change{Conditions: access.Conditions, Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: key, Value: raw,
	}}}, nil
}

func validMySQLServingAccessProof(record storedMySQLServingAccess, endpointAt, now time.Time) bool {
	at, observed := record.RecordedAt, record.Scope.ObservedAt
	return record.CandidateAccess > 0 && record.CandidateAccess < record.EndpointRevision &&
		record.EndpointRevision < record.Scope.GrantRevision &&
		record.ConsumerCount > 0 &&
		record.CredentialCount > 0 &&
		record.Review.Validate() == nil &&
		record.CertificateSHA256 != ([32]byte{}) &&
		recordcodec.IsCanonicalUTC(at) &&
		recordcodec.IsCanonicalUTC(observed) &&
		!observed.Before(endpointAt) &&
		!observed.After(at) &&
		!at.After(now) &&
		at.Sub(observed) <= mysqlInstanceAccessProofMaximumAge
}

// Task finish can run after credentials rotate or the original Agent leaves.
// The terminal Work already compared the live cohort during publication.
func (repository *Repository) readMySQLTerminalServingAccess(
	ctx context.Context,
	ref AttemptRef,
	revision, endpointRevision, servingRevision int64,
	report MySQLVerifyServingRequest,
	endpointAt time.Time,
	inputs InstanceInputs,
) (keyvalue.Condition, error) {
	return repository.readMySQLTerminalServingAccessForLease(ctx, ref, revision, endpointRevision, servingRevision,
		report, endpointAt, inputs, 0)
}

func (repository *Repository) readMySQLTerminalServingAccessForLease(
	ctx context.Context,
	ref AttemptRef,
	revision, endpointRevision, servingRevision int64,
	report MySQLVerifyServingRequest,
	endpointAt time.Time,
	inputs InstanceInputs,
	lease int64,
) (keyvalue.Condition, error) {
	key := mysqlServingAccessKey(ref.WorkID)
	if lease != 0 {
		key = mysqlReplacementServingAccessKey(ref.WorkID, lease)
	}
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if len(inputs.Access) == 0 && row == nil && report.AccessProofRevision == 0 {
		return keyvalue.Condition{Key: key}, nil
	}
	if len(inputs.Access) == 0 || row == nil || row.Version != 1 || row.ModRevision != report.AccessProofRevision ||
		row.ModRevision <= max(report.GrantRevision, lease) || row.ModRevision >= servingRevision {
		return keyvalue.Condition{}, invalidMySQLInstanceFinish()
	}
	saved, err := decode[storedMySQLServingAccess](mysqlServingAccessKind, row, key, revision)
	expected := report
	expected.AccessProofRevision, expected.ObservedAt = 0, saved.Scope.ObservedAt
	owners := 0
	for _, consumer := range inputs.Access {
		if consumer.AttachID == consumer.CredentialAttachID {
			owners++
		}
	}
	if err != nil || saved.Attempt != ref || saved.EndpointRevision != endpointRevision || saved.Scope != expected ||
		saved.LeaseRevision != lease ||
		saved.ConsumerCount != len(inputs.Access) ||
		saved.CredentialCount != owners ||
		!validMySQLServingAccessProof(saved, endpointAt, report.ObservedAt) {
		return keyvalue.Condition{}, invalidMySQLInstanceFinish()
	}
	return keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, nil
}
