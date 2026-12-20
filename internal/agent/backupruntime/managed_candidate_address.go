package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedCandidateAddressInput struct {
	Attempt           workexecution.Attempt
	Plan              backingchange.Plan
	Progress          backingchange.Cutover
	GrantRevision     int64
	Reviewed          backingchange.ManagedEndpointAuthority
	AuthorityInput    workexecution.Input
	RuntimeInput      []byte
	PriorAbsenceInput []byte
}

type ManagedCandidateAddressProof struct {
	Plan          workexecution.Input                      `json:"plan"`
	GrantRevision int64                                    `json:"grant_revision"`
	Authority     workexecution.Input                      `json:"authority"`
	Observation   backingproxy.CandidateAddressObservation `json:"observation"`
}

type managedCandidateAddressReader interface {
	InspectCandidateAddress(
		context.Context,
		backingchange.Plan,
		backingchange.ManagedEndpointAuthority,
	) (backingproxy.CandidateAddressObservation, error)
}

// RequireManagedPostgresCandidateAddress checks placement for an authenticated
// VerifyCandidate grant. The caller must keep both lifecycle claims if it
// subsequently provisions the candidate. This operation never creates it.
func RequireManagedPostgresCandidateAddress(
	ctx context.Context,
	taskRunner runner.Runner,
	authenticated workexecution.Identity,
	input ManagedCandidateAddressInput,
) (_ ManagedCandidateAddressProof, resultErr error) {
	if ctx == nil || taskRunner == nil {
		return ManagedCandidateAddressProof{}, invalidManagedCandidateAddress()
	}
	executor, err := backingproxy.New(taskRunner)
	if err != nil {
		return ManagedCandidateAddressProof{}, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return requireManagedPostgresCandidateAddress(ctx, executor, authenticated, input)
}

func requireManagedPostgresCandidateAddress(
	ctx context.Context,
	reader managedCandidateAddressReader,
	authenticated workexecution.Identity,
	input ManagedCandidateAddressInput,
) (ManagedCandidateAddressProof, error) {
	var zero ManagedCandidateAddressProof
	attempt, progress, reviewed := input.Attempt, input.Progress, input.Reviewed
	now := time.Now().UTC()
	if attempt.Validate() != nil || authenticated != attempt.Executor ||
		authenticated.Executor != workexecution.Agent ||
		attempt.Direction != workexecution.Forward ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		now.Before(*attempt.StartedAt) ||
		!now.Before(attempt.Deadline) ||
		attempt.Input != reviewed.Plan ||
		progress.Plan != attempt.Input ||
		input.GrantRevision <= 0 ||
		progress.Pending == nil ||
		len(progress.Receipts) != 0 ||
		progress.Pending.Step != backingchange.VerifyCandidate ||
		progress.Pending.Sequence != 1 ||
		progress.Validate(input.Plan) != nil {
		return zero, invalidManagedCandidateAddress()
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		input.Plan,
		reviewed,
		input.AuthorityInput,
		authenticated.HostID,
		input.RuntimeInput,
	)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	var observed backingproxy.CandidateAddressObservation
	if input.Plan.PriorAbsence != nil {
		missing, err := executionplan.OpenManagedPostgresPredecessorAbsenceFromVolumeDirectory(
			input.PriorAbsenceInput, input.Plan, reviewed, runtime.GetCompose().GetAuthorizedVolumeDir())
		if err != nil {
			return zero, err
		}
		inspector, ok := reader.(interface {
			InspectMissingCandidateAddress(context.Context, backingchange.Plan, backingchange.ManagedEndpointAuthority,
				backingchange.ManagedPostgresTopology) (backingproxy.CandidateAddressObservation, error)
		})
		if !ok {
			return zero, invalidManagedCandidateAddress()
		}
		observed, err = inspector.InspectMissingCandidateAddress(ctx, input.Plan, reviewed, missing.Topology)
		if err != nil {
			return zero, err
		}
	} else {
		observed, err = reader.InspectCandidateAddress(ctx, input.Plan, reviewed)
	}
	if err != nil {
		return zero, err
	}
	if ctx.Err() != nil ||
		backingchange.ValidateManagedPostgresCandidateAddress(input.Plan, reviewed, observed) != nil ||
		observed.ObservedAt.Before(now) ||
		observed.ObservedAt.After(time.Now()) ||
		!observed.ObservedAt.Before(attempt.Deadline) {
		return zero, invalidManagedCandidateAddress()
	}
	return ManagedCandidateAddressProof{Plan: attempt.Input, GrantRevision: input.GrantRevision,
		Authority: input.AuthorityInput, Observation: observed}, nil
}

func invalidManagedCandidateAddress() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL candidate address check requires the exact Agent, review and VerifyCandidate grant",
	)
}
