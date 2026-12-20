package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	mysqlInstanceAccessProofKind       = "backing-change-mysql-instance-access"
	mysqlInstanceAccessProofMaximumAge = 30 * time.Second
)

// MySQLInstanceAccessProof is the authenticated Agent's non-secret
// reconciliation attestation for the exact public review and consumer cohort.
type MySQLInstanceAccessProof struct {
	Consumers           workexecution.Input `json:"consumers"`
	Review              workexecution.Input `json:"review"`
	ConsumerCount       int                 `json:"consumer_count"`
	CredentialsVerified int                 `json:"credentials_verified"`
	CertificateSHA256   [32]byte            `json:"certificate_sha256"`
}

type mySQLInstanceAccessBasis struct {
	Attempt           AttemptRef          `json:"attempt"`
	ProcessGeneration [16]byte            `json:"process_generation"`
	GrantRevision     int64               `json:"grant_revision"`
	LaunchRevision    int64               `json:"launch_revision"`
	LoaderRevision    int64               `json:"loader_revision"`
	RuntimeInput      workexecution.Input `json:"runtime_input"`
	Artifact          workexecution.Input `json:"artifact"`
	Consumers         workexecution.Input `json:"consumers"`
	Deadline          time.Time           `json:"deadline"`
}

type storedMySQLInstanceAccessProof struct {
	Basis       mySQLInstanceAccessBasis       `json:"basis"`
	Observation MySQLInstanceAccessObservation `json:"observation"`
	Proof       MySQLInstanceAccessProof       `json:"proof"`
	RecordedAt  time.Time                      `json:"recorded_at"`
}

func mysqlInstanceAccessProofKey(workID string) string {
	return CandidateLaunchKey(workID) + "/mysql-access-proof"
}

// PrepareMySQLInstanceAccessProof records the completed reconciliation before
// any shutdown. A lookup needs only the exact attempt and private launch and
// loader revisions. It can replay the committed proof after shutdown without
// requiring the old container to answer another credential request.
func (repository *Repository) PrepareMySQLInstanceAccessProof(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLInstanceAccessRequest, observed *MySQLInstanceAccessProof, at time.Time,
) (PreparedCandidateCheckpoint[MySQLInstanceAccessProof], error) {
	var zero PreparedCandidateCheckpoint[MySQLInstanceAccessProof]
	var access MySQLInstanceAccess
	var err error
	if observed == nil {
		if request.Observation != (MySQLInstanceAccessObservation{}) ||
			request.ExpectedReview != (workexecution.Input{}) {
			return zero, invalidMySQLInstanceAccessProof()
		}
		access, err = repository.readMySQLInstanceAccess(ctx, ref, revision, request, at)
	} else {
		if request.ExpectedReview != observed.Review || request.ExpectedReview.Validate() != nil {
			return zero, invalidMySQLInstanceAccessProof()
		}
		access, err = repository.PrepareMySQLInstanceAccessProofReview(ctx, ref, revision, request, at)
	}
	if err != nil {
		return zero, err
	}
	defer access.Clear()
	key := mysqlInstanceAccessProofKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	return prepareMySQLInstanceAccessProof(access, rows[0], key, revision, request, observed, at)
}

func prepareMySQLInstanceAccessProof(access MySQLInstanceAccess, row *keyvalue.KeyValue, key string, revision int64,
	request MySQLInstanceAccessRequest, observed *MySQLInstanceAccessProof, at time.Time,
) (PreparedCandidateCheckpoint[MySQLInstanceAccessProof], error) {
	var zero PreparedCandidateCheckpoint[MySQLInstanceAccessProof]
	guards, err := JoinPostgresCredentialReadConditions(
		access.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: keyvalue.RevisionOf(row)}},
	)
	if err != nil {
		return zero, err
	}
	prepared := PreparedCandidateCheckpoint[MySQLInstanceAccessProof]{Change: workqueue.Change{Conditions: guards}}
	if row != nil {
		saved, err := openMySQLInstanceAccessProof(
			row,
			key,
			revision,
			access.basis,
			access.candidate,
			len(access.Consumers),
			len(access.Credentials),
			at,
		)
		if err != nil || observed != nil && (saved.Proof != *observed || saved.Observation != request.Observation) {
			return zero, invalidMySQLInstanceAccessProof()
		}
		prepared.Observation, prepared.ReplayRevision = &saved.Proof, row.ModRevision
		return prepared, nil
	}
	if observed == nil {
		return prepared, nil
	}
	record := storedMySQLInstanceAccessProof{
		Basis:       access.basis,
		Observation: request.Observation,
		Proof:       *observed,
		RecordedAt:  at,
	}
	if len(guards)+1 > keyvalue.MaximumOperations ||
		!validMySQLInstanceAccessProof(record, access.candidate, len(access.Consumers), len(access.Credentials), at) {
		return zero, invalidMySQLInstanceAccessProof()
	}
	raw, err := encode(mysqlInstanceAccessProofKind, record)
	if err != nil {
		return zero, err
	}
	prepared.Observation = &record.Proof
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}

func openMySQLInstanceAccessProof(row *keyvalue.KeyValue, key string, revision int64, basis mySQLInstanceAccessBasis,
	candidate mySQLInstanceAccessCandidate, consumers, credentials int, at time.Time,
) (storedMySQLInstanceAccessProof, error) {
	saved, err := decode[storedMySQLInstanceAccessProof](mysqlInstanceAccessProofKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision <= basis.LoaderRevision || saved.Basis != basis ||
		!validMySQLInstanceAccessProof(saved, candidate, consumers, credentials, at) {
		return storedMySQLInstanceAccessProof{}, invalidMySQLInstanceAccessProof()
	}
	return saved, nil
}

func validMySQLInstanceAccessProof(record storedMySQLInstanceAccessProof, candidate mySQLInstanceAccessCandidate,
	consumers, credentials int, at time.Time,
) bool {
	proof, observed := record.Proof, record.Observation
	return consumers > 0 && credentials > 0 && proof.Consumers == record.Basis.Consumers &&
		proof.Review.Validate() == nil &&
		proof.ConsumerCount == consumers &&
		proof.CredentialsVerified == credentials &&
		proof.CertificateSHA256 != ([32]byte{}) &&
		recordcodec.IsCanonicalUTC(record.RecordedAt) &&
		recordcodec.IsCanonicalUTC(observed.StartedAt) &&
		recordcodec.IsCanonicalUTC(observed.ObservedAt) &&
		record.RecordedAt.Before(record.Basis.Deadline) &&
		!record.RecordedAt.After(at) &&
		record.RecordedAt.Sub(observed.ObservedAt) <= mysqlInstanceAccessProofMaximumAge &&
		candidate.matches(observed, record.RecordedAt)
}

func invalidMySQLInstanceAccessProof() error {
	return conflict(
		"MySQL private access reconciliation proof differs from its isolated candidate or reviewed credential cohort",
	)
}

func (repository *Repository) readMySQLHandoffAccessProof(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	inputs InstanceInputs,
	grantRevision, launchRevision, loaderRevision int64,
	candidate mySQLInstanceAccessCandidate,
	at time.Time,
) (storedMySQLInstanceAccessProof, keyvalue.Condition, []keyvalue.Condition, error) {
	var zero storedMySQLInstanceAccessProof
	plan, revision := loaded.state.Plan, loaded.view.Work.ReadRevision
	process, processGuard, err := repository.readMySQLCurrentStartProcess(
		ctx,
		ref,
		revision,
		loaded.view.ExecutorRevision,
	)
	if err != nil {
		return zero, keyvalue.Condition{}, nil, err
	}
	reviewed, err := repository.readPostgresCandidateAccess(ctx, plan, inputs.Access, revision)
	if err != nil {
		return zero, keyvalue.Condition{}, nil, err
	}
	defer reviewed.Clear()
	basis := mySQLInstanceAccessBasis{Attempt: ref, ProcessGeneration: process, GrantRevision: grantRevision,
		LaunchRevision: launchRevision, LoaderRevision: loaderRevision, RuntimeInput: plan.CandidateInput,
		Artifact: *plan.RestoreArtifact, Consumers: plan.Consumers, Deadline: loaded.view.Attempt.Attempt.Deadline}
	key := mysqlInstanceAccessProofKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, keyvalue.Condition{}, nil, err
	}
	defer keyvalue.ClearValues(rows)
	proof, err := openMySQLInstanceAccessProof(
		rows[0],
		key,
		revision,
		basis,
		candidate,
		len(reviewed.Consumers),
		len(reviewed.Credentials),
		at,
	)
	if err != nil {
		return zero, keyvalue.Condition{}, nil, err
	}
	return proof, keyvalue.Condition{
			Key:         key,
			ModRevision: rows[0].ModRevision,
		}, append(
			reviewed.Conditions,
			processGuard,
		), nil
}
