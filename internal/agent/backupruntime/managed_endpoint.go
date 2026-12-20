package backupruntime

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedEndpointSwitchInput struct {
	Attempt        workexecution.Attempt
	Plan           backingchange.Plan
	Progress       backingchange.Cutover
	GrantRevision  int64
	Reviewed       backingchange.ManagedEndpointAuthority
	AuthorityInput workexecution.Input
	// Candidate is the authenticated, committed EnableCandidate readback
	// for this assignment, delivered independently of the endpoint admission.
	Candidate executionplan.StartedBackingPostgresCandidate
}

type AdmitManagedEndpointSwitch func(context.Context, workexecution.Attempt, int64) (backingchange.ManagedEndpointAdmission, error)

type managedEndpointExecutor interface {
	Switch(
		context.Context,
		backingproxy.Selection,
		backingendpoint.ManagedTransition,
		backingproxy.RecordMutation,
	) (backingproxy.Receipt, error)
	ReconcileSwitch(
		context.Context,
		backingproxy.Selection,
		backingendpoint.ManagedTransition,
	) (backingproxy.Receipt, error)
}

// SwitchManagedBackingEndpoint applies only the pending SwitchEndpoint effect
// of the authenticated Agent assignment. The enclosing worker owns the
// native and local lifecycle claims across admission, host effect and receipt.
func SwitchManagedBackingEndpoint(ctx context.Context, taskRunner runner.Runner, input ManagedEndpointSwitchInput,
	admit AdmitManagedEndpointSwitch, verifyActivation func(context.Context) error,
) (_ backingchange.ManagedEndpointSwitchReport, resultErr error) {
	if ctx == nil || taskRunner == nil || admit == nil || verifyActivation == nil {
		return backingchange.ManagedEndpointSwitchReport{}, invalidManagedEndpointSwitchInput()
	}
	executor, err := backingproxy.New(taskRunner)
	if err != nil {
		return backingchange.ManagedEndpointSwitchReport{}, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return switchManagedBackingEndpoint(ctx, executor, input, admit, verifyActivation)
}

func switchManagedBackingEndpoint(
	ctx context.Context,
	executor managedEndpointExecutor,
	input ManagedEndpointSwitchInput,
	admit AdmitManagedEndpointSwitch,
	verifyActivation func(context.Context) error,
) (backingchange.ManagedEndpointSwitchReport, error) {
	var zero backingchange.ManagedEndpointSwitchReport
	selected, err := openManagedEndpointSwitch(input, time.Now().UTC())
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	admission, err := admit(ctx, input.Attempt, input.GrantRevision)
	if err != nil {
		return zero, err
	}
	if !matchesManagedEndpointAdmission(input, admission) || ctx.Err() != nil {
		return zero, invalidManagedEndpointSwitchInput()
	}
	transition := input.Reviewed.Transition
	var receipt backingproxy.Receipt
	if admission.Replay {
		receipt, err = executor.ReconcileSwitch(ctx, selected, transition)
	} else {
		receipt, err = executor.Switch(ctx, selected, transition, func(
			actionCtx context.Context, actual backingproxy.Selection, actualTransition backingendpoint.ManagedTransition,
		) error {
			if actual != selected || actualTransition != transition || actionCtx.Err() != nil {
				return invalidManagedEndpointSwitchInput()
			}
			if err := verifyActivation(actionCtx); err != nil {
				return err
			}
			return actionCtx.Err()
		})
	}
	if err != nil {
		return zero, err
	}
	if input.Plan.Operation == backingchange.ChangeRuntime {
		if err := verifyActivation(ctx); err != nil {
			return zero, err
		}
	}
	sealed, err := transition.Seal()
	if err != nil {
		return zero, err
	}
	digest := sealed.AfterDigest()
	at := time.Now().UTC()
	if ctx.Err() != nil || at.Before(admission.AdmittedAt) || !at.Before(input.Attempt.Deadline) ||
		receipt.ContainerID != selected.Proxy.ContainerID || !receipt.StartedAt.Equal(selected.Proxy.StartedAt) ||
		!receipt.Observation.Converged(
			transition.After.Generation,
		) || receipt.ConfigSHA256 != hex.EncodeToString(digest[:]) {
		return zero, invalidManagedEndpointSwitchInput()
	}
	return backingchange.ManagedEndpointSwitchReport{
		GrantRevision: input.GrantRevision, DispatchRevision: admission.Revision, Authority: input.AuthorityInput,
		Original: input.Reviewed.Original, Candidate: input.Progress.Pending.Target, Proxy: input.Reviewed.Proxy,
		Observation: receipt.Observation, ConfigSHA256: receipt.ConfigSHA256, ObservedAt: at,
	}, nil
}

func openManagedEndpointSwitch(input ManagedEndpointSwitchInput, now time.Time) (backingproxy.Selection, error) {
	if input.Attempt.StartedAt == nil || now.Before(*input.Attempt.StartedAt) || !now.Before(input.Attempt.Deadline) ||
		input.Candidate.StartedAt.After(now) {
		return backingproxy.Selection{}, invalidManagedEndpointSwitchInput()
	}
	return openManagedEndpointTopology(input)
}

func openManagedEndpointTopology(input ManagedEndpointSwitchInput) (backingproxy.Selection, error) {
	var zero backingproxy.Selection
	attempt, plan, reviewed := input.Attempt, input.Plan, input.Reviewed
	reference, err := reviewed.Reference(plan)
	if err != nil || reference != input.AuthorityInput || attempt.Validate() != nil ||
		attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Executor.HostID != reviewed.HostID || attempt.Input != reviewed.Plan || attempt.StartedAt == nil ||
		attempt.FinishedAt != nil || input.GrantRevision <= 0 ||
		input.Progress.Validate(plan) != nil || len(input.Progress.Receipts) != 4 || input.Progress.Pending == nil {
		return zero, invalidManagedEndpointSwitchInput()
	}
	effect, enabled := *input.Progress.Pending, input.Progress.Receipts[3]
	started := input.Candidate
	generation, err := started.Prepared.Generation()
	if err != nil || executionplan.ValidateManagedPostgresCandidateNetwork(started, reviewed) != nil ||
		effect.Step != backingchange.SwitchEndpoint ||
		effect.EndpointEpoch != reviewed.Transition.After.Generation ||
		enabled.Effect.Step != backingchange.EnableCandidate ||
		enabled.Observed != generation ||
		effect.Target != generation ||
		effect.After != enabled.Proof ||
		started.Prepared.Input != reviewed.CandidateInput ||
		started.Prepared.ContainerID == reviewed.Proxy.ContainerID ||
		started.Prepared.DataVolumeID != reviewed.CandidateVolumeID ||
		started.StartedAt.Before(*attempt.StartedAt) {
		return zero, invalidManagedEndpointSwitchInput()
	}
	return managedPostgresEndpointSelection(plan, reviewed, started), nil
}

func managedPostgresEndpointSelection(plan backingchange.Plan, reviewed backingchange.ManagedEndpointAuthority,
	started executionplan.StartedBackingPostgresCandidate,
) backingproxy.Selection {
	return backingproxy.Selection{
		ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, Proxy: backingproxy.Runtime(reviewed.Proxy),
		Destination: backingproxy.Runtime{
			ContainerID: started.Prepared.ContainerID, ImageID: started.Prepared.LocalImageID, StartedAt: started.StartedAt,
			ServiceID: reviewed.CandidateServiceID, ComposeName: reviewed.CandidateComposeName,
			AppliedPlanID: plan.ID, RenderGeneration: reviewed.CandidateRenderGeneration,
		},
		DestinationEndpointID: started.EndpointID, ConsumerNetwork: backingproxy.Network(reviewed.ConsumerNetwork),
		ConsumerEndpointID: reviewed.ConsumerEndpointID, ConsumerIP: reviewed.ConsumerIP,
		UpstreamNetwork: backingproxy.Network(reviewed.UpstreamNetwork),
	}
}

// VerifyManagedPostgresEndpointServing checks the stable proxy's active,
// restart and saved configuration without admitting another route change.
func VerifyManagedPostgresEndpointServing(
	ctx context.Context,
	commands runner.Runner,
	bound executionplan.BoundBackingChange,
	started executionplan.StartedBackingPostgresCandidate,
) (resultErr error) {
	if ctx == nil || commands == nil || bound.ManagedEndpoint == nil {
		return invalidManagedEndpointSwitchInput()
	}
	authority := *bound.ManagedEndpoint
	reference, err := authority.Reference(bound.Plan)
	if err != nil || reference != bound.ManagedEndpointInput ||
		executionplan.ValidateManagedPostgresCandidateNetwork(started, authority) != nil {
		return invalidManagedEndpointSwitchInput()
	}
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	selected := managedPostgresEndpointSelection(bound.Plan, authority, started)
	observed, err := proxy.Inspect(ctx, selected, authority.Transition)
	if err != nil {
		return err
	}
	if !observed.Converged(authority.Transition.After.Generation) {
		return invalidManagedEndpointSwitchInput()
	}
	return nil
}

func matchesManagedEndpointAdmission(
	input ManagedEndpointSwitchInput,
	admission backingchange.ManagedEndpointAdmission,
) bool {
	at, attempt := admission.AdmittedAt, input.Attempt
	return admission.Authority == input.Reviewed && admission.AuthorityInput == input.AuthorityInput &&
		admission.Effect == *input.Progress.Pending && admission.GrantRevision == input.GrantRevision &&
		admission.Revision > admission.GrantRevision && !at.Before(*attempt.StartedAt) && at.Before(attempt.Deadline)
}

func invalidManagedEndpointSwitchInput() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed Backing Service endpoint switch requires the exact reviewed topology and started candidate",
	)
}
