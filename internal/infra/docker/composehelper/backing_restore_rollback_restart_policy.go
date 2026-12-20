package composehelper

import (
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresRollbackRestartAuthority struct {
	StartGrant PostgresRollbackEnableGrant
	Started    executionplan.PostgresRollbackStartedReport
	Serving    executionplan.PostgresRollbackServingReport
	Receipt    executionplan.PostgresRollbackServingReceipt
}

type PostgresRollbackRestartGrant struct {
	ServingRevision int64
	Revision        int64
	ApprovedPolicy  backingchange.RestartPolicy
	AdmittedAt      time.Time
	Replay          bool
}

type PostgresRollbackRestartObservation struct {
	Original   executionplan.PostgresRollbackStartedRuntime
	Candidate  executionplan.PostgresRollbackFencedRuntime
	Policy     backingchange.RestartPolicy
	ObservedAt time.Time
}

type PostgresRollbackRestartReadback struct {
	PostgresRollbackRestartObservation
	GrantRevision int64
}

// AdmitPostgresRollbackRestartPolicy commits the single write admission
// against the proven serving original and stopped candidate. A lost response
// spends that admission and can authorize only later readback.
type AdmitPostgresRollbackRestartPolicy func(context.Context, PostgresRollbackRestartObservation, backingchange.RestartPolicy) (PostgresRollbackRestartGrant, error)

// RestoreDirectPostgresRollbackRestartPolicy restores the exact active
// restart policy after the Controller has committed VerifyOriginalServing.
// The caller authenticates the serving receipt and holds the lifecycle claim.
// An originally disabled policy requires no mutation and uses the existing
// serving proof.
func RestoreDirectPostgresRollbackRestartPolicy(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackEnableInput,
	authority PostgresRollbackRestartAuthority,
	admit AdmitPostgresRollbackRestartPolicy,
) (PostgresRollbackRestartReadback, error) {
	policy, err := openPostgresRollbackRestartPolicy(ctx, input, authority)
	if err != nil {
		return PostgresRollbackRestartReadback{}, err
	}
	if taskRunner == nil || admit == nil {
		return PostgresRollbackRestartReadback{}, invalidPostgresRollbackRestartPolicy()
	}
	return restorePostgresRollbackRestartPolicy(ctx, authority, policy, admit, postgresRollbackRestartEffects{
		inspect: func(ctx context.Context, restored bool) (PostgresRollbackRestartObservation, error) {
			return inspectPostgresRollbackRestartPolicy(ctx, taskRunner, input, authority, policy, restored)
		},
		update: func(ctx context.Context, id string, policy backingchange.RestartPolicy) error {
			return updatePostgresRollbackRestartPolicy(ctx, taskRunner, id, policy)
		},
	})
}

// ReconcileDirectPostgresRollbackRestartPolicy only proves an already-applied
// policy under a committed grant. It cannot change Docker policy or Start.
func ReconcileDirectPostgresRollbackRestartPolicy(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackEnableInput,
	authority PostgresRollbackRestartAuthority,
	grant PostgresRollbackRestartGrant,
) (PostgresRollbackRestartReadback, error) {
	policy, err := openPostgresRollbackRestartPolicy(ctx, input, authority)
	if err != nil {
		return PostgresRollbackRestartReadback{}, err
	}
	if taskRunner == nil || !grant.Replay || !validPostgresRollbackRestartGrant(ctx, authority, policy, grant) {
		return PostgresRollbackRestartReadback{}, invalidPostgresRollbackRestartPolicy()
	}
	seen, err := inspectPostgresRollbackRestartPolicy(ctx, taskRunner, input, authority, policy, true)
	if err != nil {
		return PostgresRollbackRestartReadback{}, err
	}
	return postgresRollbackRestartReadback(authority, grant, seen)
}

func openPostgresRollbackRestartPolicy(
	ctx context.Context,
	input PostgresRollbackEnableInput,
	authority PostgresRollbackRestartAuthority,
) (
	backingchange.RestartPolicy, error,
) {
	var zero backingchange.RestartPolicy
	if !validPostgresRollbackEnableInput(ctx, input) ||
		!validPostgresRollbackEnableGrant(ctx, input, authority.StartGrant) {
		return zero, invalidPostgresRollbackRestartPolicy()
	}
	prior, err := validateDirectPostgresRollbackInspection(input.Inspection)
	if err != nil {
		return zero, err
	}
	expectedNetwork, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil {
		return zero, err
	}
	receipt, observed, started := authority.Receipt, authority.Serving, authority.Started
	if started.GrantRevision != authority.StartGrant.Revision || observed.StartedRevision <= started.GrantRevision ||
		receipt.Revision <= observed.StartedRevision || receipt.ServingProof.Validate() != nil ||
		receipt.ServingProof.ID != input.Pending.Plan.ID || observed.Original != started.Original ||
		observed.Candidate != started.Candidate || !observed.Primary ||
		observed.StableAlias != backingendpoint.New(
			prior.Target.ServiceID,
		) || observed.NetworkName != expectedNetwork ||
		observed.CheckedAt.Before(started.ObservedAt) || observed.ObservedAt.Before(observed.CheckedAt) ||
		receipt.RecordedAt.Before(observed.ObservedAt) || receipt.RecordedAt.After(time.Now()) {
		return zero, invalidPostgresRollbackRestartPolicy()
	}
	policy := prior.Target.RestartPolicy
	if !activePostgresRollbackRestartPolicy(policy) {
		return zero, invalidPostgresRollbackRestartPolicy()
	}
	return policy, nil
}

func inspectPostgresRollbackRestartPolicy(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackEnableInput,
	authority PostgresRollbackRestartAuthority,
	policy backingchange.RestartPolicy,
	restored bool,
) (PostgresRollbackRestartObservation, error) {
	seen, err := inspectPostgresRollbackOriginalRuntime(ctx, taskRunner, input, authority.StartGrant, restored)
	if err != nil {
		return PostgresRollbackRestartObservation{}, err
	}
	if !matchesPostgresRollbackServing(seen, authority.Started) || seen.Original.RestartDisabled == restored {
		return PostgresRollbackRestartObservation{}, invalidPostgresRollbackRestartPolicy()
	}
	if !restored {
		policy = backingchange.RestartPolicy{Name: "no"}
	}
	return PostgresRollbackRestartObservation{
		Original:   authority.Started.Original,
		Candidate:  authority.Started.Candidate,
		Policy:     policy,
		ObservedAt: seen.ObservedAt,
	}, nil
}

func updatePostgresRollbackRestartPolicy(
	ctx context.Context,
	taskRunner runner.Runner,
	id string,
	policy backingchange.RestartPolicy,
) error {
	if !workloadimage.LocalIDValid("sha256:"+id) || !activePostgresRollbackRestartPolicy(policy) {
		return invalidPostgresRollbackRestartPolicy()
	}
	flag := "--restart=" + policy.Name
	if policy.Name == "on-failure" {
		flag += ":" + strconv.Itoa(policy.MaximumRetryCount)
	}
	result, err := runEntryCommand(ctx, postgresRollbackAgentRunner{Runner: taskRunner}, runner.RunCmdOpts{
		Name: DockerExecutable, Args: []string{"container", "update", flag, id},
	})
	clear(result.Stdout)
	return err
}

func activePostgresRollbackRestartPolicy(policy backingchange.RestartPolicy) bool {
	switch policy.Name {
	case "always", "unless-stopped":
		return policy.MaximumRetryCount == 0
	case "on-failure":
		return policy.MaximumRetryCount >= 0
	default:
		return false
	}
}

func invalidPostgresRollbackRestartPolicy() error {
	return errs.New(
		errs.KindStateConflict,
		"retained PostgreSQL restart policy needs the exact serving original, fenced replacement and committed policy grant",
	)
}
