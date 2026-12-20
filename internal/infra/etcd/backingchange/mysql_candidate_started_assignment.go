package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ReadMySQLCommittedStartedAssignment projects the already committed Docker
// observation and receipt from the original authenticated attempt. The
// transcript carries no new authorization to start a container.
func (repository *Repository) ReadMySQLCommittedStartedAssignment(ctx context.Context, ref AttemptRef, revision int64,
	at time.Time,
) (*agentpb.BackingChangeMySQLCommittedStarted, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return nil, err
	}
	if err := loaded.validateRunning(at); err != nil {
		return nil, err
	}
	saved, err := repository.readMySQLCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return nil, err
	}
	report, err := encodeRetainedMySQLStartReport(loaded.view.Attempt.Attempt, saved, at)
	if err != nil {
		return nil, err
	}
	ack, err := executionplan.EncodeMySQLCandidateStartedAck(report, saved.Receipt, saved.Revision)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLCommittedStarted{Report: report, Ack: ack}, nil
}

func encodeRetainedMySQLStartReport(attempt workexecution.Attempt, saved MySQLCandidateEnabledEvidence, at time.Time,
) (*agentpb.BackingChangeMySQLCandidateStartedReport, error) {
	if len(saved.Recovery) == 0 {
		return encodeMySQLCommittedStartReport(attempt, saved.Request, at)
	}
	if saved.Request.ObservedAt.After(at) {
		return nil, invalidMySQLCandidateEnabled()
	}
	recovered, err := openRetainedMySQLStartReadback(attempt, saved.Request, saved.Recovery, saved.Revision)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeRecoveredMySQLCandidateStarted(recovered)
}

func encodeMySQLCommittedStartReport(attempt workexecution.Attempt, request MySQLCandidateEnabledRequest, at time.Time,
) (*agentpb.BackingChangeMySQLCandidateStartedReport, error) {
	if request.ObservedAt.After(at) {
		return nil, invalidMySQLCandidateEnabled()
	}
	return executionplan.EncodeMySQLCandidateStartedReport(attempt, executionplan.MySQLCandidateStartedWireObservation{
		Intent: executionplan.MySQLCandidateStartWireIntent{
			Grant: request.Grant, GrantRevision: request.GrantRevision,
			FinalDataProof: request.Grant.After, Candidate: request.Started.Prepared,
		},
		DispatchRevision: request.DispatchRevision, StartedAt: request.Started.StartedAt,
		ObservedAt: request.ObservedAt, Network: request.Started.Network,
		EndpointID: request.Started.EndpointID, Address: request.Started.Address,
	})
}
