package backupruntime

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const maximumManagedEndpointContinuation = 2 * time.Minute

type InterruptedManagedEndpointSwitchInput struct {
	Bound                 executionplan.BoundBackingChange
	Forward               workexecution.Attempt
	Replacement           workexecution.Identity
	Candidate             executionplan.StartedBackingPostgresCandidate
	Admission             backingchange.ManagedEndpointAdmission
	ContinuationRevision  int64
	ContinuationExpiresAt time.Time
	RuntimeInput          []byte
	VolumeRoot            string
}

// ObserveInterruptedManagedEndpointSwitch reopens the captured switch on its
// original host. The caller authenticates the replacement and holds its local
// claim. A durable, unexpired continuation can finish the same transition.
func ObserveInterruptedManagedEndpointSwitch(ctx context.Context, commands runner.Runner,
	input InterruptedManagedEndpointSwitchInput,
) (_ backingchange.ManagedEndpointSwitchReport, resultErr error) {
	if ctx == nil || commands == nil {
		return backingchange.ManagedEndpointSwitchReport{}, invalidManagedEndpointSwitchInput()
	}
	deadline, bounded := ctx.Deadline()
	now := time.Now().UTC()
	if !bounded || !now.Before(deadline) {
		return backingchange.ManagedEndpointSwitchReport{}, invalidManagedEndpointSwitchInput()
	}
	selected, err := openInterruptedManagedEndpointSwitch(input, now)
	if err != nil {
		return backingchange.ManagedEndpointSwitchReport{}, err
	}
	if input.ContinuationRevision != 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, input.ContinuationExpiresAt)
		defer cancel()
	}
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return backingchange.ManagedEndpointSwitchReport{}, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	fence := func(ctx context.Context) error {
		return VerifyManagedPostgresStartedWriterBoundary(
			ctx,
			commands,
			input.Bound,
			input.VolumeRoot,
			input.Candidate,
			0,
		)
	}
	var finalFence func(context.Context) error
	if input.Bound.ManagedPredecessorAbsence != nil {
		finalFence = func(ctx context.Context) error {
			return VerifyManagedPostgresStartedWriterBoundary(
				ctx,
				commands,
				input.Bound,
				input.VolumeRoot,
				input.Candidate,
				input.Bound.ManagedEndpoint.Transition.After.Generation,
			)
		}
	}
	if missing := input.Bound.ManagedPredecessorAbsence; missing != nil && input.ContinuationRevision != 0 {
		engine, err := backingfence.New(input.VolumeRoot)
		if err != nil {
			return backingchange.ManagedEndpointSwitchReport{}, err
		}
		defer func() {
			if err := engine.Close(); err != nil {
				resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
			}
		}()
		fence = func(ctx context.Context) error {
			return engine.ProveMissingManagedSwitchPostgres(
				ctx,
				commands,
				*missing,
				input.Bound.Plan,
				*input.Bound.ManagedEndpoint,
				input.Bound.Runtime,
				input.Candidate,
			)
		}
	}
	return readInterruptedManagedEndpointSwitch(ctx, input, selected, interruptedManagedEndpointReaders{
		fence: fence, finalFence: finalFence,
		health: func(ctx context.Context) (composehelper.ServingPostgresRestore, error) {
			return composehelper.VerifyInterruptedManagedPostgresSwitch(
				ctx,
				commands,
				composehelper.ManagedPostgresRestoreHealthInput{
					Bound: input.Bound, Attempt: input.Forward, RuntimeInput: input.RuntimeInput, VolumeRoot: input.VolumeRoot,
				},
				input.Candidate,
			)
		},
		route:         proxy.ReconcileSwitch,
		continueRoute: proxy.Switch,
	})
}

func openInterruptedManagedEndpointSwitch(
	input InterruptedManagedEndpointSwitchInput,
	now time.Time,
) (backingproxy.Selection, error) {
	var zero backingproxy.Selection
	bound, forward, replacement, admission := input.Bound, input.Forward, input.Replacement, input.Admission
	if !workexecution.SameAssignment(bound.Attempt, forward) || bound.Attempt.FinishedAt != nil ||
		(bound.Attempt.StartedAt != nil && (forward.StartedAt == nil || !bound.Attempt.StartedAt.Equal(*forward.StartedAt))) ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != forward.Executor.HostID ||
		replacement.Generation <= forward.Executor.Generation || bound.ManagedEndpoint == nil || bound.ManagedPostgresPriorTopology() == nil ||
		bound.VerifiedPostgresCandidate == nil || *bound.VerifiedPostgresCandidate != input.Candidate.Prepared ||
		bound.StartedPostgresCandidate == nil || *bound.StartedPostgresCandidate != input.Candidate ||
		bound.StartedPostgresDispatchRevision <= 0 || bound.StartedPostgresDispatchRevision >= bound.PendingGrantRevision ||
		!admission.Replay || admission.AdmittedAt.IsZero() || admission.AdmittedAt.Location() != time.UTC || now.Before(admission.AdmittedAt) ||
		environmentpath.ValidateRoot(input.VolumeRoot) != nil {
		return zero, invalidManagedEndpointSwitchInput()
	}
	switchInput := ManagedEndpointSwitchInput{Attempt: forward, Plan: bound.Plan, Progress: bound.Cutover,
		GrantRevision: bound.PendingGrantRevision, Reviewed: *bound.ManagedEndpoint, AuthorityInput: bound.ManagedEndpointInput,
		Candidate: input.Candidate}
	// Candidate identity and startup belong to the forward attempt. A later
	// first dispatch is allowed only with its matching continuation authority.
	selected, err := openManagedEndpointSwitch(switchInput, input.Candidate.StartedAt)
	if err != nil || !validInterruptedManagedEndpointAdmission(input, switchInput, now) {
		return zero, invalidManagedEndpointSwitchInput()
	}
	if missing := bound.ManagedPredecessorAbsence; missing != nil {
		if bound.ManagedPredecessor != nil || missing.Validate(input.VolumeRoot) != nil ||
			bound.Plan.PriorAbsence == nil ||
			*bound.Plan.PriorAbsence != bound.ManagedEndpoint.OriginalAbsence {
			return zero, invalidManagedEndpointSwitchInput()
		}
		return selected, nil
	}
	prior, err := executionplan.CaptureManagedPostgresPredecessor(
		bound.Plan,
		*bound.ManagedEndpoint,
		*bound.ManagedPredecessor,
	)
	clear(prior)
	if err != nil {
		return zero, invalidManagedEndpointSwitchInput()
	}
	return selected, nil
}

func validInterruptedManagedEndpointAdmission(
	input InterruptedManagedEndpointSwitchInput,
	captured ManagedEndpointSwitchInput,
	now time.Time,
) bool {
	admission, expiry := input.Admission, input.ContinuationExpiresAt
	revision := input.ContinuationRevision
	if !admission.AdmittedAt.After(input.Candidate.StartedAt) {
		return false
	}
	if revision == 0 {
		return expiry.IsZero() && matchesManagedEndpointAdmission(captured, admission)
	}
	if revision < admission.Revision || expiry.Location() != time.UTC || !now.Before(expiry) ||
		!admission.AdmittedAt.Before(expiry) || expiry.After(now.Add(maximumManagedEndpointContinuation)) ||
		revision == admission.Revision && expiry.After(admission.AdmittedAt.Add(maximumManagedEndpointContinuation)) {
		return false
	}
	return admission.Revision > captured.GrantRevision &&
		admission.GrantRevision == captured.GrantRevision && admission.Effect == *captured.Progress.Pending &&
		admission.Authority == captured.Reviewed && admission.AuthorityInput == captured.AuthorityInput
}

type interruptedManagedEndpointReaders struct {
	fence         func(context.Context) error
	finalFence    func(context.Context) error
	health        func(context.Context) (composehelper.ServingPostgresRestore, error)
	route         func(context.Context, backingproxy.Selection, backingendpoint.ManagedTransition) (backingproxy.Receipt, error)
	continueRoute func(context.Context, backingproxy.Selection, backingendpoint.ManagedTransition, backingproxy.RecordMutation) (backingproxy.Receipt, error)
}

func readInterruptedManagedEndpointSwitch(ctx context.Context, input InterruptedManagedEndpointSwitchInput,
	selected backingproxy.Selection, read interruptedManagedEndpointReaders,
) (backingchange.ManagedEndpointSwitchReport, error) {
	var zero backingchange.ManagedEndpointSwitchReport
	admission, reviewed := input.Admission, *input.Bound.ManagedEndpoint
	transition := reviewed.Transition
	sealed, err := transition.Seal()
	if err != nil {
		return zero, err
	}
	if err := read.fence(ctx); err != nil {
		return zero, err
	}
	serving, err := read.health(ctx)
	if err != nil {
		return zero, err
	}
	proof := executionplan.PostgresServingObservation{Candidate: serving.Started, ServerVersion: serving.ServerVersion,
		PostmasterStartedAt: serving.PostmasterStartedAt, ObservedAt: serving.VerifiedAt}
	if proof.Validate() != nil || proof.Candidate != input.Candidate || proof.ObservedAt.Before(admission.AdmittedAt) {
		return zero, invalidManagedEndpointSwitchInput()
	}
	receipt, err := reconcileInterruptedManagedEndpoint(ctx, input, selected, transition, proof, read)
	if err != nil {
		return zero, err
	}
	digest := sealed.AfterDigest()
	if receipt.ContainerID != selected.Proxy.ContainerID || !receipt.StartedAt.Equal(selected.Proxy.StartedAt) ||
		!receipt.Observation.Converged(
			transition.After.Generation,
		) || receipt.ConfigSHA256 != hex.EncodeToString(digest[:]) {
		return zero, invalidManagedEndpointSwitchInput()
	}
	finalFence := read.finalFence
	if finalFence == nil {
		finalFence = read.fence
	}
	if err := finalFence(ctx); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	observedAt := time.Now().UTC()
	if observedAt.Before(proof.ObservedAt) ||
		input.ContinuationRevision != 0 && !observedAt.Before(input.ContinuationExpiresAt) {
		return zero, invalidManagedEndpointSwitchInput()
	}
	return backingchange.ManagedEndpointSwitchReport{
		GrantRevision: admission.GrantRevision, DispatchRevision: admission.Revision, Authority: admission.AuthorityInput,
		Original: reviewed.Original, Candidate: admission.Effect.Target, Proxy: reviewed.Proxy, Observation: receipt.Observation,
		ConfigSHA256: receipt.ConfigSHA256, ObservedAt: observedAt,
	}, nil
}

func reconcileInterruptedManagedEndpoint(
	ctx context.Context,
	input InterruptedManagedEndpointSwitchInput,
	selected backingproxy.Selection,
	transition backingendpoint.ManagedTransition,
	proof executionplan.PostgresServingObservation,
	read interruptedManagedEndpointReaders,
) (backingproxy.Receipt, error) {
	if input.ContinuationRevision == 0 {
		return read.route(ctx, selected, transition)
	}
	if !time.Now().Before(input.ContinuationExpiresAt) {
		return backingproxy.Receipt{}, invalidManagedEndpointSwitchInput()
	}
	return read.continueRoute(ctx, selected, transition, func(
		actionCtx context.Context, actual backingproxy.Selection, actualTransition backingendpoint.ManagedTransition,
	) error {
		if actual != selected || actualTransition != transition || !time.Now().Before(input.ContinuationExpiresAt) {
			return invalidManagedEndpointSwitchInput()
		}
		if err := read.fence(actionCtx); err != nil {
			return err
		}
		current, err := read.health(actionCtx)
		if err != nil {
			return err
		}
		if current.Started != proof.Candidate || current.ServerVersion != proof.ServerVersion ||
			!current.PostmasterStartedAt.Equal(
				proof.PostmasterStartedAt,
			) || current.VerifiedAt.Before(proof.ObservedAt) ||
			!time.Now().Before(input.ContinuationExpiresAt) {
			return invalidManagedEndpointSwitchInput()
		}
		if err := read.fence(actionCtx); err != nil {
			return err
		}
		return actionCtx.Err()
	})
}
