package pginstancebackup

import (
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func (executor *RestoreExecutor) RetireRestoreCandidate(
	ctx context.Context,
	request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
) error {
	return executor.runtime.RetireRestoreCandidate(ctx, request, launch)
}

func (executor *RestoreExecutor) RetireUnacknowledgedRestoreCandidate(
	ctx context.Context,
	request RestoreCandidateRequest,
) error {
	return executor.runtime.RetireUnacknowledgedRestoreCandidate(ctx, request)
}

// RequireRestoreCandidateAbsent proves that neither the retained container ID
// nor another occupant of the attempt's private name remains present.
func (executor *RestoreExecutor) RequireRestoreCandidateAbsent(
	ctx context.Context,
	request RestoreCandidateRequest,
	retainedID string,
) error {
	if err := validateRestoreCandidate(request); err != nil {
		return err
	}
	if retainedID != "" {
		if !validContainerID(retainedID) {
			return errs.New(errs.KindStateConflict, "retained PostgreSQL candidate has an invalid container identity")
		}
		absent, err := executor.runtime.writerAbsent(ctx, retainedID)
		if err != nil {
			return err
		}
		if !absent {
			return errs.New(errs.KindStateConflict, "retained PostgreSQL candidate still exists")
		}
	}
	id, err := executor.runtime.findContainer(ctx, restoreCandidateName(request))
	if err != nil {
		return err
	}
	if id != "" {
		return errs.New(errs.KindStateConflict, "the private PostgreSQL candidate name remains occupied")
	}
	return nil
}
