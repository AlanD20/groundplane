package composehelper

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresRestartPolicyInput struct {
	Health         ManagedPostgresRestoreHealthInput
	Serving        executionplan.PostgresServingObservation
	Switch         backingchange.ManagedEndpointSwitchReport
	SwitchRevision int64
	ApprovedPolicy backingchange.RestartPolicy
}

type ManagedPostgresRestartPolicyObservation struct {
	Serving      executionplan.PostgresServingObservation
	Endpoint     backingendpoint.ManagedObservation
	ConfigSHA256 string
	Policy       backingchange.RestartPolicy
}

type ManagedPostgresRestartPolicyGrant struct {
	SwitchRevision int64
	Revision       int64
	ApprovedPolicy backingchange.RestartPolicy
	AdmittedAt     time.Time
	ExpiresAt      time.Time
	Replay         bool
}

type ManagedPostgresRestartPolicyReadback struct {
	ManagedPostgresRestartPolicyObservation
	GrantRevision int64
}

// AdmitManagedPostgresRestartPolicy binds a durable write grant to the
// captured serving runtime and exact reviewed policy. A replay only reads.
type AdmitManagedPostgresRestartPolicy func(context.Context, ManagedPostgresRestartPolicyObservation,
	backingchange.RestartPolicy) (ManagedPostgresRestartPolicyGrant, error)

// RestoreManagedPostgresCandidateRestartPolicy reopens the authenticated
// candidate and committed switch under the caller's Backing lifecycle claim.
// The caller authenticates ApprovedPolicy and holds the claim until the
// returned readback is settled.
func RestoreManagedPostgresCandidateRestartPolicy(ctx context.Context, commands runner.Runner,
	input ManagedPostgresRestartPolicyInput, admit AdmitManagedPostgresRestartPolicy,
) (_ ManagedPostgresRestartPolicyReadback, resultErr error) {
	var zero ManagedPostgresRestartPolicyReadback
	if ctx == nil || commands == nil || admit == nil {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	spec, err := openManagedPostgresRestartPolicy(ctx, input)
	if err != nil {
		return zero, err
	}
	engine, err := backingfence.New(input.Health.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	local := postgresRollbackAgentRunner{Runner: commands}
	return restoreManagedPostgresRestartPolicy(ctx, input, admit, managedPostgresRestartPolicyEffects{
		inspect: func(ctx context.Context) (ManagedPostgresRestartPolicyObservation, error) {
			return inspectManagedPostgresRestartPolicy(
				ctx,
				local,
				input,
				spec,
				proxy.ReconcileSwitch,
				func(ctx context.Context) error {
					bound := input.Health.Bound
					if missing := bound.ManagedPredecessorAbsence; missing != nil {
						current, err := inspectManagedPostgresCandidatePolicy(ctx, local, input, spec)
						if err != nil {
							return err
						}
						authority := *bound.ManagedEndpoint
						return engine.ProveMissingManagedStartedPostgres(ctx, commands, *missing, bound.Plan, authority,
							bound.Runtime, input.Serving.Candidate, current, authority.Transition.After.Generation)
					}
					return verifyManagedPostgresStartOriginal(ctx, engine, input.Health.VolumeRoot,
						*bound.ManagedPredecessor, input.Serving.Candidate.StartedAt)
				},
			)
		},
		update: func(ctx context.Context, id string, policy backingchange.RestartPolicy) error {
			return updatePostgresRollbackRestartPolicy(ctx, commands, id, policy)
		},
	})
}

func openManagedPostgresRestartPolicy(
	ctx context.Context,
	input ManagedPostgresRestartPolicyInput,
) (dormantPostgresSpec, error) {
	var zero dormantPostgresSpec
	bound, attempt, serving, report := input.Health.Bound, input.Health.Attempt, input.Serving, input.Switch
	deadline, bounded := ctx.Deadline()
	now := time.Now().UTC()
	if !bounded || !now.Before(deadline) || ctx.Err() != nil ||
		!matchesManagedPostgresRestoreAttempt(
			bound,
			attempt,
		) || !activePostgresRollbackRestartPolicy(input.ApprovedPolicy) ||
		serving.Validate() != nil || len(bound.Cutover.Receipts) < 5 ||
		bound.StartedPostgresCandidate == nil || *bound.StartedPostgresCandidate != serving.Candidate ||
		bound.StartedPostgresDispatchRevision <= 0 || bound.StartedPostgresDispatchRevision >= report.GrantRevision ||
		report.DispatchRevision <= report.GrantRevision || input.SwitchRevision <= report.DispatchRevision ||
		serving.Candidate.StartedAt.Before(
			*attempt.StartedAt,
		) || !serving.Candidate.StartedAt.Before(attempt.Deadline) ||
		report.ObservedAt.IsZero() || report.ObservedAt.Before(serving.Candidate.StartedAt) ||
		serving.ObservedAt.Before(report.ObservedAt) || serving.ObservedAt.After(now) {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	authority := *bound.ManagedEndpoint
	reference, err := authority.Reference(bound.Plan)
	if err != nil || reference != bound.ManagedEndpointInput || report.Authority != reference ||
		report.Proxy != authority.Proxy || report.Original != authority.Original ||
		executionplan.ValidateManagedPostgresCandidateNetwork(serving.Candidate, authority) != nil {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	generation, err := serving.Candidate.Prepared.Generation()
	switchReceipt := bound.Cutover.Receipts[4]
	if err != nil || switchReceipt.Effect.Step != backingchange.SwitchEndpoint ||
		switchReceipt.Observed != generation || report.Candidate != generation ||
		switchReceipt.ObservedEndpointEpoch != authority.Transition.After.Generation ||
		!report.Observation.Converged(switchReceipt.ObservedEndpointEpoch) {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	sealed, err := authority.Transition.Seal()
	if err != nil {
		return zero, err
	}
	digest := sealed.AfterDigest()
	if report.ConfigSHA256 != hex.EncodeToString(digest[:]) {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	spec, err := openManagedPostgresCandidateRuntime(
		bound,
		input.Health.RuntimeInput,
		input.Health.VolumeRoot,
		serving.Candidate.Prepared,
	)
	if err != nil {
		return zero, err
	}
	if !spec.service.GetHasHealthcheck() {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	return spec, nil
}

func inspectManagedPostgresRestartPolicy(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRestartPolicyInput,
	spec dormantPostgresSpec,
	observeRoute func(context.Context, backingproxy.Selection, backingendpoint.ManagedTransition) (backingproxy.Receipt, error),
	verifyFence func(context.Context) error,
) (ManagedPostgresRestartPolicyObservation, error) {
	var zero ManagedPostgresRestartPolicyObservation
	if err := verifyFence(ctx); err != nil {
		return zero, err
	}
	before, err := inspectManagedPostgresCandidatePolicy(ctx, commands, input, spec)
	if err != nil {
		return zero, err
	}
	healthy, err := probeServingPostgresRestore(ctx, commands, input.Serving.Candidate)
	if err != nil {
		return zero, err
	}
	authority := *input.Health.Bound.ManagedEndpoint
	proof, err := observeRoute(ctx, managedPostgresRestartPolicyEndpoint(input), authority.Transition)
	if err != nil {
		return zero, err
	}
	after, err := inspectManagedPostgresCandidatePolicy(ctx, commands, input, spec)
	if err != nil {
		return zero, err
	}
	route := input.Switch
	if before != after || proof.ContainerID != route.Proxy.ContainerID ||
		!proof.StartedAt.Equal(route.Proxy.StartedAt) ||
		proof.Observation != route.Observation ||
		proof.ConfigSHA256 != route.ConfigSHA256 {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	if err := verifyFence(ctx); err != nil {
		return zero, err
	}
	return ManagedPostgresRestartPolicyObservation{
		Serving: executionplan.PostgresServingObservation{
			Candidate:           healthy.Started,
			ServerVersion:       healthy.ServerVersion,
			PostmasterStartedAt: healthy.PostmasterStartedAt,
			ObservedAt:          time.Now().UTC(),
		},
		Endpoint: proof.Observation, ConfigSHA256: proof.ConfigSHA256, Policy: after,
	}, ctx.Err()
}

func managedPostgresRestartPolicyEndpoint(input ManagedPostgresRestartPolicyInput) backingproxy.Selection {
	bound, started := input.Health.Bound, input.Serving.Candidate
	authority := *bound.ManagedEndpoint
	return backingproxy.Selection{
		ProjectID: bound.Plan.BackingProject, EnvironmentID: bound.Plan.Environment,
		Proxy: backingproxy.Runtime(authority.Proxy),
		Destination: backingproxy.Runtime{
			ContainerID: started.Prepared.ContainerID, ImageID: started.Prepared.LocalImageID, StartedAt: started.StartedAt,
			ServiceID: authority.CandidateServiceID, ComposeName: authority.CandidateComposeName,
			AppliedPlanID: bound.Plan.ID, RenderGeneration: authority.CandidateRenderGeneration,
		},
		DestinationEndpointID: started.EndpointID, ConsumerNetwork: backingproxy.Network(authority.ConsumerNetwork),
		ConsumerEndpointID: authority.ConsumerEndpointID, ConsumerIP: authority.ConsumerIP,
		UpstreamNetwork: backingproxy.Network(authority.UpstreamNetwork),
	}
}

func inspectManagedPostgresCandidatePolicy(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRestartPolicyInput,
	spec dormantPostgresSpec,
) (backingchange.RestartPolicy, error) {
	var zero backingchange.RestartPolicy
	bound, started := input.Health.Bound, input.Serving.Candidate
	if err := verifyManagedPostgresCandidateInputs(ctx, commands, spec, bound, input.Health.RuntimeInput, input.Health.VolumeRoot, started.Prepared); err != nil {
		return zero, err
	}
	if err := verifyManagedPostgresStartBridge(ctx, commands, spec.network, *bound.ManagedPostgresPriorTopology(), &started); err != nil {
		return zero, err
	}
	format := strings.TrimSuffix(dormantManagedContainerFormat, "}") +
		`,"MaximumRetryCount":{{json .HostConfig.RestartPolicy.MaximumRetryCount}}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, started.Prepared.ContainerID}})
	if err != nil {
		return zero, err
	}
	defer clear(result.Stdout)
	var actual struct {
		managedPostgresStartedContainer
		MaximumRetryCount *int
	}
	if json.Unmarshal(result.Stdout, &actual) != nil || actual.MaximumRetryCount == nil {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	policy := backingchange.RestartPolicy{Name: actual.RestartName, MaximumRetryCount: *actual.MaximumRetryCount}
	if policy != (backingchange.RestartPolicy{Name: "no"}) && policy != input.ApprovedPolicy {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	// Policy has already been checked exactly. Reuse the physical identity
	// verifier, whose policy check otherwise expects the initial Start state.
	actual.RestartName = "no"
	observed, err := actual.evidence(
		spec,
		started.Prepared,
		*bound.ManagedEndpoint,
		started.StartedAt,
		input.Health.Attempt.Deadline,
		time.Now(),
	)
	if err != nil || observed != started || actual.State.Health == nil || actual.State.Health.Status != "healthy" {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	return policy, nil
}

func invalidManagedPostgresRestartPolicy() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL restart policy requires the exact serving candidate, converged switch and durable grant",
	)
}
