package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type MySQLCandidateEnabledCheckpointRequest struct {
	Attempt     *agentpb.WorkAttemptIdentity
	Observation native.MySQLCandidateEnabledRequest
}

type MySQLCandidateEnabledCheckpointProof struct {
	Receipt  change.Receipt
	Revision int64
}

// MySQLCandidateEnabledCheckpoint commits or replays the native Docker
// observation in the authenticated attempt's current session.
func (owner *InstanceRestoreWork) MySQLCandidateEnabledCheckpoint(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request MySQLCandidateEnabledCheckpointRequest,
) (MySQLCandidateEnabledCheckpointProof, error) {
	var zero MySQLCandidateEnabledCheckpointProof
	report := request.Observation
	if owner == nil || ctx == nil || request.Attempt == nil || report.Grant.Step != change.EnableCandidate ||
		report.Grant.Sequence != 4 || report.GrantRevision <= 0 || report.DispatchRevision <= report.GrantRevision {
		return zero, errs.New(
			errs.KindStateConflict,
			"MySQL running observation requires its authenticated enable grant and dispatch",
		)
	}
	session, err := authorization.Conditions()
	if err != nil {
		return zero, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.Attempt)
	if err != nil {
		return zero, err
	}
	attempt := view.Attempt.Attempt
	if report.Grant.Plan != attempt.Input {
		return zero, errs.New(errs.KindStateConflict, "MySQL running observation belongs to another restore plan")
	}
	ref := backingChangeAttemptRef(attempt)
	prepared, err := owner.changes.PrepareMySQLCandidateEnabled(
		ctx,
		ref,
		view.Work.ReadRevision,
		report,
		time.Now().UTC(),
	)
	if err != nil {
		return zero, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		report.GrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return zero, err
	}
	return MySQLCandidateEnabledCheckpointProof{Receipt: prepared.Receipt, Revision: revision}, nil
}
