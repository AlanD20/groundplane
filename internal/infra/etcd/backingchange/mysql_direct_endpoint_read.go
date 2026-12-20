package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type MySQLDirectEndpointEvidence struct {
	Receipt    change.Receipt
	Request    MySQLDirectEndpointRequest
	Revision   int64
	Conditions []keyvalue.Condition
	Recovery   []byte
}

// ReadMySQLCommittedEndpointAssignment projects a committed Direct endpoint
// observation using the original authenticated start transcript.
func (repository *Repository) ReadMySQLCommittedEndpointAssignment(ctx context.Context, ref AttemptRef, revision int64,
	at time.Time,
) (*agentpb.BackingChangeMySQLCommittedEndpoint, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return nil, err
	}
	if err := loaded.validateRunning(at); err != nil {
		return nil, err
	}
	saved, err := repository.readMySQLDirectEndpoint(ctx, ref, revision, loaded)
	if err != nil {
		return nil, err
	}
	request := saved.Request
	if request.ObservedAt.After(at) {
		return nil, invalidMySQLDirectEndpoint()
	}
	started, err := encodeMySQLCommittedStartReport(loaded.view.Attempt.Attempt, request.Started, at)
	if err != nil {
		return nil, err
	}
	report, err := encodeRetainedMySQLEndpointReport(loaded.view.Attempt.Attempt, saved, started)
	if err != nil {
		return nil, err
	}
	ack, err := executionplan.EncodeMySQLDirectEndpointAck(report, saved.Receipt, saved.Revision)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLCommittedEndpoint{Report: report, Ack: ack}, nil
}

// ReadMySQLDirectEndpoint reopens the committed endpoint and all of its
// original start authorities without querying acquired runtime state again.
func (repository *Repository) ReadMySQLDirectEndpoint(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (MySQLDirectEndpointEvidence, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return MySQLDirectEndpointEvidence{}, err
	}
	return repository.readMySQLDirectEndpoint(ctx, ref, revision, loaded)
}

func (repository *Repository) readMySQLDirectEndpoint(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot,
) (MySQLDirectEndpointEvidence, error) {
	var zero MySQLDirectEndpointEvidence
	if len(loaded.state.Cutover.Receipts) < 5 {
		return zero, invalidMySQLDirectEndpoint()
	}
	started, err := repository.readMySQLCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	return repository.readMySQLDirectEndpointFromStart(ctx, ref, revision, loaded, started)
}

func (repository *Repository) readMySQLHistoricalDirectEndpoint(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot,
) (MySQLDirectEndpointEvidence, error) {
	if len(loaded.state.Cutover.Receipts) < 5 {
		return MySQLDirectEndpointEvidence{}, invalidMySQLDirectEndpoint()
	}
	started, _, err := repository.readMySQLHistoricalCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return MySQLDirectEndpointEvidence{}, err
	}
	return repository.readMySQLDirectEndpointFromStart(ctx, ref, revision, loaded, started)
}

func (repository *Repository) readMySQLDirectEndpointFromStart(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, started MySQLCandidateEnabledEvidence,
) (MySQLDirectEndpointEvidence, error) {
	var zero MySQLDirectEndpointEvidence
	receipt := loaded.state.Cutover.Receipts[4]
	saved, recorded, guards, err := readMySQLCommittedReceipt[storedMySQLDirectEndpoint](ctx, repository, ref, revision,
		receipt, mysqlDirectEndpointKey(ref.WorkID), mysqlDirectEndpointKind)
	if err != nil {
		return zero, err
	}
	if saved.Attempt != ref || saved.StartedProof != started.Receipt.Proof || saved.Request.Grant != receipt.Effect ||
		saved.Request.GrantRevision != guards[2].ModRevision || receipt.Observed != saved.Request.Grant.Target ||
		!matchesMySQLDirectEndpointRequest(saved.Request, loaded.state.Plan, started) {
		return zero, invalidMySQLDirectEndpoint()
	}
	if len(saved.Recovery) != 0 {
		startReport, err := encodeRetainedMySQLStartReport(
			loaded.view.Attempt.Attempt,
			started,
			saved.Request.ObservedAt,
		)
		if err != nil {
			return zero, err
		}
		if _, err := openRetainedMySQLEndpointReadback(loaded.view.Attempt.Attempt, saved.Request, saved.Recovery, recorded, startReport); err != nil {
			return zero, err
		}
	}
	guards, err = keyvalue.MergeExactGuards(guards, started.Conditions)
	if err != nil {
		return zero, err
	}
	return MySQLDirectEndpointEvidence{Receipt: receipt, Request: saved.Request, Revision: recorded, Conditions: guards,
		Recovery: saved.Recovery}, nil
}

func encodeRetainedMySQLEndpointReport(attempt workexecution.Attempt, saved MySQLDirectEndpointEvidence,
	started *agentpb.BackingChangeMySQLCandidateStartedReport,
) (*agentpb.BackingChangeMySQLDirectEndpointReport, error) {
	request := saved.Request
	if len(saved.Recovery) == 0 {
		return executionplan.EncodeMySQLDirectEndpointReport(
			started,
			request.Grant,
			request.GrantRevision,
			request.ObservedAt,
			request.StableAlias,
		)
	}
	report, err := openRetainedMySQLEndpointReadback(attempt, request, saved.Recovery, saved.Revision, started)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeRecoveredMySQLDirectEndpoint(report)
}
