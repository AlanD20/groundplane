package composehelper

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresRestoreStartInput struct {
	Bound        executionplan.BoundBackingChange
	Attempt      workexecution.Attempt
	Progress     backingchange.Cutover
	RuntimeInput []byte
	VolumeRoot   string
	Candidate    executionplan.DormantBackingCandidate
}

// ManagedPostgresRestoreStartAdmission is the authenticated, durable decision
// for a single Docker start. A replay may only inspect the admitted result.
type ManagedPostgresRestoreStartAdmission struct {
	Effect           backingchange.Effect
	GrantRevision    int64
	DispatchRevision int64
	AdmittedAt       time.Time
	Replay           bool
}

// StartManagedPostgresRestoreCandidate starts only the reviewed dormant
// container on the private upstream bridge. It does not update the proxy,
// adopt another runtime, or verify PostgreSQL serving readiness.
func StartManagedPostgresRestoreCandidate(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRestoreStartInput,
	admission ManagedPostgresRestoreStartAdmission,
) (_ StartedPostgresRestore, resultErr error) {
	var zero StartedPostgresRestore
	if ctx == nil || commands == nil {
		return zero, invalidPostgresRestoreEnable()
	}
	spec, err := openManagedPostgresRestoreStart(input, admission)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	engine, err := backingfence.New(input.VolumeRoot)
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
	authority := *input.Bound.ManagedEndpoint
	prior := *input.Bound.ManagedPostgresPriorTopology()
	// This adapter uses the native Agent's bound volume root and daemon.
	// Only the separate Compose helper mounts its scratch working directory.
	localCommands := postgresRollbackAgentRunner{Runner: commands}
	return dispatchManagedPostgresRestoreStart(
		ctx,
		localCommands,
		input.Candidate,
		admission,
		managedPostgresStartChecks{
			dormant: func(ctx context.Context) error {
				if err := verifyManagedPostgresCandidateInputs(ctx, localCommands, spec, input.Bound, input.RuntimeInput, input.VolumeRoot, input.Candidate); err != nil {
					return err
				}
				return inspectManagedRestoreDormantContainer(ctx, localCommands, spec, input.Candidate.ContainerID,
					input.Candidate.ConfigSHA256, authority, *input.Attempt.StartedAt)
			},
			started: func(ctx context.Context) (StartedPostgresRestore, error) {
				if err := verifyManagedPostgresCandidateInputs(ctx, localCommands, spec, input.Bound, input.RuntimeInput, input.VolumeRoot, input.Candidate); err != nil {
					return zero, err
				}
				return inspectManagedPostgresStartedContainer(ctx, localCommands, spec, input.Candidate, authority,
					admission.AdmittedAt, input.Attempt.Deadline)
			},
			boundary: func(ctx context.Context, started *StartedPostgresRestore) error {
				if missing := input.Bound.ManagedPredecessorAbsence; missing != nil {
					if started == nil {
						_, err := engine.ProveMissingManagedDormantPostgres(ctx, commands, *missing, input.Candidate,
							func(ctx context.Context) error {
								return VerifyManagedPostgresFenceCandidate(
									ctx,
									commands,
									input.Bound,
									input.RuntimeInput,
									input.VolumeRoot,
									input.Candidate,
									*input.Attempt.StartedAt,
								)
							})
						return err
					}
					return engine.ProveMissingManagedStartedPostgres(
						ctx,
						commands,
						*missing,
						input.Bound.Plan,
						authority,
						input.Bound.Runtime,
						*started,
						backingchange.RestartPolicy{Name: "no"},
						authority.Transition.Before.Generation,
					)
				}
				if err := verifyManagedPostgresStartProxy(ctx, proxy, input.Bound.Plan, authority, prior); err != nil {
					return err
				}
				if err := verifyManagedPostgresStartBridge(ctx, localCommands, spec.network, prior, started); err != nil {
					return err
				}
				return verifyManagedPostgresStartOriginal(ctx, engine, input.VolumeRoot, prior, admission.AdmittedAt)
			},
		},
	)
}

func openManagedPostgresRestoreStart(input ManagedPostgresRestoreStartInput,
	admission ManagedPostgresRestoreStartAdmission,
) (dormantPostgresSpec, error) {
	var zero dormantPostgresSpec
	bound, started := input.Bound, input.Attempt
	plan, candidate, cutover := bound.Plan, input.Candidate, input.Progress
	if !matchesManagedPostgresRestoreAttempt(bound, started) || admission.AdmittedAt.Before(*started.StartedAt) ||
		!admission.AdmittedAt.Before(started.Deadline) || admission.AdmittedAt.After(time.Now()) ||
		admission.GrantRevision <= 0 || admission.DispatchRevision <= admission.GrantRevision ||
		cutover.Validate(plan) != nil || len(cutover.Receipts) != 3 || cutover.Pending == nil ||
		*cutover.Pending != admission.Effect || admission.Effect.Step != backingchange.EnableCandidate ||
		started.Input != cutover.Plan ||
		len(bound.Cutover.Receipts) > len(cutover.Receipts) ||
		!slices.Equal(bound.Cutover.Receipts, cutover.Receipts[:len(bound.Cutover.Receipts)]) ||
		!extendsManagedPostgresStartProgress(bound, cutover, admission.GrantRevision) {
		return zero, invalidPostgresRestoreEnable()
	}
	generation, err := candidate.Generation()
	if err != nil || generation != admission.Effect.Target || generation.Runtime != cutover.Receipts[0].Proof {
		return zero, invalidPostgresRestoreEnable()
	}
	return openManagedPostgresCandidateRuntime(bound, input.RuntimeInput, input.VolumeRoot, candidate)
}

func matchesManagedPostgresRestoreAttempt(bound executionplan.BoundBackingChange, started workexecution.Attempt) bool {
	return bound.Plan.Mode == backingchange.Managed &&
		executionplan.ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) == nil &&
		bound.ManagedEndpoint != nil && bound.ManagedPostgresPriorTopology() != nil &&
		workexecution.SameAssignment(
			bound.Attempt,
			started,
		) && started.StartedAt != nil && !started.StartedAt.IsZero() &&
		started.FinishedAt == nil && bound.Attempt.FinishedAt == nil && started.Direction == workexecution.Forward &&
		(bound.Attempt.StartedAt == nil || started.StartedAt.Equal(*bound.Attempt.StartedAt)) &&
		!started.StartedAt.Before(started.AssignedAt) && started.StartedAt.Before(started.Deadline) &&
		bound.Cutover.Validate(bound.Plan) == nil && bound.Cutover.Plan == started.Input
}

func openManagedPostgresCandidateRuntime(bound executionplan.BoundBackingChange, runtimeInput []byte, volumeRoot string,
	candidate executionplan.DormantBackingCandidate,
) (dormantPostgresSpec, error) {
	var zero dormantPostgresSpec
	plan := bound.Plan
	if candidate.Input != plan.CandidateInput ||
		bound.VerifiedPostgresCandidate != nil && *bound.VerifiedPostgresCandidate != candidate {
		return zero, invalidPostgresRestoreEnable()
	}
	authority, prior := *bound.ManagedEndpoint, *bound.ManagedPostgresPriorTopology()
	if candidate.ContainerID == prior.Primary.ContainerID || candidate.ContainerID == authority.Proxy.ContainerID ||
		candidate.DataDevice == prior.PrimaryStorage.Device && candidate.DataInode == prior.PrimaryStorage.Inode {
		return zero, foreignDormantPostgresRestore()
	}
	if bound.ManagedPredecessorAbsence == nil {
		retained, err := executionplan.CaptureManagedPostgresPredecessor(plan, authority, prior)
		clear(retained)
		if err != nil {
			return zero, err
		}
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(plan, authority, bound.ManagedEndpointInput,
		bound.Attempt.Executor.HostID, runtimeInput)
	if err != nil {
		return zero, err
	}
	network, err := networkname.New(authority.UpstreamNetwork.ID)
	if err != nil {
		return zero, err
	}
	spec, err := openDormantPostgresRuntimeSpec(DormantPostgresRestoreInput{
		Plan: plan, RuntimeInput: runtimeInput, VolumeRoot: volumeRoot, Adopted: managedPostgresStartStorage(candidate),
	}, runtime, network)
	if err != nil {
		return zero, err
	}
	if candidate.ArtifactID != spec.artifact.GetArtifactId() || candidate.LocalImageID != spec.image {
		return zero, foreignDormantPostgresRestore()
	}
	return spec, nil
}

func extendsManagedPostgresStartProgress(
	bound executionplan.BoundBackingChange,
	cutover backingchange.Cutover,
	revision int64,
) bool {
	if bound.Cutover.Pending == nil {
		return bound.PendingGrantRevision == 0
	}
	index := len(bound.Cutover.Receipts)
	if index == len(cutover.Receipts) {
		return *bound.Cutover.Pending == *cutover.Pending && bound.PendingGrantRevision == revision
	}
	return bound.PendingGrantRevision > 0 && bound.PendingGrantRevision < revision &&
		*bound.Cutover.Pending == cutover.Receipts[index].Effect
}

func managedPostgresStartStorage(
	candidate executionplan.DormantBackingCandidate,
) pginstancebackup.RestoreCandidateTransfer {
	return pginstancebackup.RestoreCandidateTransfer{
		VolumeID:     candidate.DataVolumeID,
		DockerVolume: candidate.DataDockerName,
		DataDevice:   candidate.DataDevice,
		DataInode:    candidate.DataInode,
	}
}

type managedPostgresStartChecks struct {
	dormant  func(context.Context) error
	started  func(context.Context) (StartedPostgresRestore, error)
	boundary func(context.Context, *StartedPostgresRestore) error
}

func dispatchManagedPostgresRestoreStart(
	ctx context.Context,
	commands runner.Runner,
	candidate executionplan.DormantBackingCandidate,
	admission ManagedPostgresRestoreStartAdmission,
	checks managedPostgresStartChecks,
) (StartedPostgresRestore, error) {
	var zero StartedPostgresRestore
	var startErr error
	if !admission.Replay {
		if err := checks.dormant(ctx); err != nil {
			return zero, err
		}
		if err := checks.boundary(ctx, nil); err != nil {
			return zero, err
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{"container", "start", candidate.ContainerID}})
		startErr = err
		if err == nil && strings.TrimSpace(string(result.Stdout)) != candidate.ContainerID {
			startErr = postgresRestoreStartUncertain()
		}
		clear(result.Stdout)
	}
	started, err := checks.started(ctx)
	if err != nil {
		if startErr != nil {
			return zero, postgresRestoreCommandError(
				startErr,
				"Docker could not confirm dispatch of the Managed PostgreSQL restore candidate start",
			)
		}
		return zero, err
	}
	if err := checks.boundary(ctx, &started); err != nil {
		return zero, err
	}
	confirmed, err := checks.started(ctx)
	if err != nil {
		return zero, err
	}
	if confirmed != started {
		return zero, postgresRestoreStartUncertain()
	}
	return confirmed, ctx.Err()
}
