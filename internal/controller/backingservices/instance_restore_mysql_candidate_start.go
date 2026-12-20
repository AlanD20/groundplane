package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type MySQLCandidateStartAction string

const (
	LookupMySQLCandidateStart MySQLCandidateStartAction = "lookup"
	AdmitMySQLCandidateStart  MySQLCandidateStartAction = "admit"
)

type MySQLCandidateStartCheckpointRequest struct {
	Attempt *agentpb.WorkAttemptIdentity
	Action  MySQLCandidateStartAction
	Intent  native.MySQLCandidateStartRequest
}

// MySQLCandidateStartProof reports the original admission. MayDispatch is
// true only on the reply to the session that won its first guarded insert.
type MySQLCandidateStartProof struct {
	Revision    int64
	AdmittedAt  time.Time
	MayDispatch bool
}

// MySQLCandidateStartCheckpoint attests guarded absence or commits one start
// intent under the authenticated native attempt. It returns nil on a proven
// absent lookup. A saved admission is read-only on either action.
func (owner *InstanceRestoreWork) MySQLCandidateStartCheckpoint(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request MySQLCandidateStartCheckpointRequest,
) (*MySQLCandidateStartProof, error) {
	if owner == nil || ctx == nil || request.validate() != nil {
		return nil, invalidMySQLCandidateStartCheckpoint()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.Attempt)
	if err != nil {
		return nil, err
	}
	attempt := view.Attempt.Attempt
	if request.Intent.Grant.Plan != attempt.Input {
		return nil, invalidMySQLCandidateStartCheckpoint()
	}
	ref, readRevision, at := backingChangeAttemptRef(attempt), view.Work.ReadRevision, time.Now().UTC()
	var prepared native.PreparedMySQLCandidateStart
	switch request.Action {
	case LookupMySQLCandidateStart:
		prepared, err = owner.changes.LookupMySQLCandidateStart(ctx, ref, readRevision, request.Intent, at)
	case AdmitMySQLCandidateStart:
		prepared, err = owner.changes.PrepareMySQLCandidateStart(ctx, ref, readRevision, request.Intent, at)
	}
	if err != nil {
		return nil, err
	}
	return owner.commitMySQLCandidateStartCheckpoint(ctx, request, ref, prepared, session)
}

func (request MySQLCandidateStartCheckpointRequest) validate() error {
	intent := request.Intent
	generation, err := intent.Candidate.Candidate.Generation()
	if request.Attempt == nil || executionplan.RejectUnknown(request.Attempt) != nil ||
		(request.Action != LookupMySQLCandidateStart && request.Action != AdmitMySQLCandidateStart) ||
		intent.GrantRevision <= 0 || intent.Grant.Step != change.EnableCandidate || intent.Grant.Sequence != 4 ||
		intent.Grant.Plan.Validate() != nil || intent.FinalDataProof.Validate() != nil || intent.Grant.After != intent.FinalDataProof ||
		intent.Grant.CandidateInput != (workexecution.Input{}) || intent.Grant.FinalCommit != (workexecution.Input{}) || intent.Grant.EndpointEpoch != 0 ||
		intent.Candidate.Validate() != nil || err != nil || intent.Grant.Target != generation {
		return invalidMySQLCandidateStartCheckpoint()
	}
	return nil
}

func (owner *InstanceRestoreWork) commitMySQLCandidateStartCheckpoint(
	ctx context.Context,
	request MySQLCandidateStartCheckpointRequest,
	ref native.AttemptRef,
	prepared native.PreparedMySQLCandidateStart,
	session []keyvalue.Condition,
) (*MySQLCandidateStartProof, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	first := len(prepared.Change.Mutations) == 1
	grantRevision := request.Intent.GrantRevision
	admission := prepared.Admission
	switch {
	case admission == nil:
		if request.Action != LookupMySQLCandidateStart || len(prepared.Change.Mutations) != 0 ||
			prepared.ReplayRevision != 0 {
			return nil, invalidMySQLCandidateStartCheckpoint()
		}
	case admission.Attempt != ref || admission.Request != request.Intent ||
		admission.Process == ([16]byte{}) || admission.AdmittedAt.IsZero():
		return nil, invalidMySQLCandidateStartCheckpoint()
	case first:
		if request.Action != AdmitMySQLCandidateStart || prepared.ReplayRevision != 0 {
			return nil, invalidMySQLCandidateStartCheckpoint()
		}
	default:
		if len(prepared.Change.Mutations) != 0 || prepared.ReplayRevision <= grantRevision {
			return nil, invalidMySQLCandidateStartCheckpoint()
		}
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		grantRevision,
		prepared.ReplayRevision,
	)
	if err != nil || admission == nil {
		return nil, err
	}
	return &MySQLCandidateStartProof{Revision: revision, AdmittedAt: admission.AdmittedAt, MayDispatch: first}, nil
}

func invalidMySQLCandidateStartCheckpoint() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL candidate start requires the authenticated attempt and exact native enable grant",
	)
}
