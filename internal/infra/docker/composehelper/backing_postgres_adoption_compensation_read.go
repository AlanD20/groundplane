package composehelper

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func (resume *adoptionCompensation) readStage(
	ctx context.Context,
	step adoptionCompensationStage,
) (adoptionCompensationState, error) {
	switch step {
	case executionplan.ManagedPostgresAdoptionDisableProxyRestart, executionplan.ManagedPostgresAdoptionStopProxy,
		executionplan.ManagedPostgresAdoptionRemoveProxy:
		return resume.readCandidate(ctx, false)
	case executionplan.ManagedPostgresAdoptionDisablePrimaryRestart, executionplan.ManagedPostgresAdoptionStopPrimary,
		executionplan.ManagedPostgresAdoptionRemovePrimary:
		return resume.readCandidate(ctx, true)
	case executionplan.ManagedPostgresAdoptionRemoveUpstream:
		return resume.readPrivateResource(ctx, true)
	case executionplan.ManagedPostgresAdoptionRemoveSocket:
		return resume.readPrivateResource(ctx, false)
	case executionplan.ManagedPostgresAdoptionStartIncumbent,
		executionplan.ManagedPostgresAdoptionRestoreIncumbentPolicy:
		return resume.readIncumbent(ctx, executionplan.ManagedPostgresAdoptionCompensationGrant{})
	default:
		return adoptionCompensationState{}, invalidManagedPostgresAdoptionCustody()
	}
}

func (resume *adoptionCompensation) readCandidate(
	ctx context.Context,
	primary bool,
) (adoptionCompensationState, error) {
	var zero adoptionCompensationState
	runtime := resume.runtime
	created, started := executionplan.ManagedPostgresAdoptionCreateProxy, executionplan.ManagedPostgresAdoptionStartProxy
	policyEnabled := executionplan.ManagedPostgresAdoptionEnableProxyRestart
	expectedID := runtime.proxyID
	enabled := backingchange.RestartPolicy{Name: "unless-stopped"}
	if primary {
		created, started = executionplan.ManagedPostgresAdoptionCreatePrimary, executionplan.ManagedPostgresAdoptionStartPrimary
		policyEnabled, expectedID = executionplan.ManagedPostgresAdoptionEnablePrimaryRestart, runtime.primaryID
		enabled = runtime.incumbent.prior.Target.RestartPolicy
	}
	actual, err := runtime.readAdoptionContainer(ctx, resume.commands, primary)
	if err != nil {
		return zero, err
	}
	if actual.ID == "" {
		return adoptionCompensationState{
				id:     expectedID,
				absent: true,
			}, requireManagedProvisionContainerAbsent(
				ctx,
				resume.commands,
				expectedID,
			)
	}
	create, issued := resume.boundaries[created]
	if !issued || expectedID != "" && actual.ID != expectedID ||
		actual.Created.Before(create.Grant.AdmittedAt) || !actual.Created.Before(create.Grant.ExpiresAt) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	state := actual.State
	if state == nil || state.Paused || state.Restarting || state.Dead {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if neverStartedPostgres(state) {
		if !runtime.isDormantContainer(actual, primary) {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
		return adoptionCompensationState{id: actual.ID, stopped: true, disabled: true}, nil
	}
	start, issued := resume.boundaries[started]
	boot := state.StartedAt.UTC()
	if !issued || boot.Before(start.Grant.AdmittedAt) || !boot.Before(start.Grant.ExpiresAt) ||
		start.Report != nil && !boot.Equal(start.Report.StartedAt) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	policy, err := readPostgresReplicationCurrentRestartPolicy(ctx, resume.commands, actual.ID)
	if err != nil {
		return zero, err
	}
	disabled := policy == (backingchange.RestartPolicy{Name: "no"})
	_, enabledAdmitted := resume.boundaries[policyEnabled]
	if !disabled && (!enabledAdmitted || policy != enabled) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	stopped := state.Status == "exited" && !state.Running && state.PID == 0
	if stopped {
		if !runtime.hasInactiveAdoptionAttachments(actual.dormantPostgresContainer, primary) {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
	} else if !state.Running || state.Status != "running" || state.PID <= 0 ||
		runtime.verifyAdoptionAttachments(actual, primary) != nil {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	return adoptionCompensationState{id: actual.ID, startedAt: boot, stopped: stopped, disabled: disabled}, nil
}

func (resume *adoptionCompensation) readPrivateResource(
	ctx context.Context,
	upstream bool,
) (adoptionCompensationState, error) {
	var zero adoptionCompensationState
	stage := executionplan.ManagedPostgresAdoptionCreateSocket
	runtime := resume.runtime
	id, device, creation := "", "volume", "{{json .CreatedAt}}"
	var err error
	if upstream {
		stage, device, creation = executionplan.ManagedPostgresAdoptionCreateUpstream, "network", "{{json .Created}}"
		id, err = runtime.readUpstream(ctx, resume.commands, false)
	} else {
		var present bool
		present, err = inspectPostgresSocketVolume(ctx, resume.commands, *runtime.primarySpec.socket)
		if present {
			id = runtime.primarySpec.socket.DockerName()
		}
	}
	if err != nil {
		return zero, err
	}
	bound, issued := resume.boundaries[stage]
	if id == "" {
		// Looking up the reviewed name is insufficient after a known bridge
		// was renamed. Require positively absent exact Docker ID as well.
		if upstream && runtime.upstreamID != "" {
			if err := resume.requireExactUpstreamAbsent(ctx); err != nil {
				return zero, err
			}
		}
		if bound.Report != nil {
			id = bound.Report.ObjectID
		}
		return adoptionCompensationState{id: id, absent: true}, nil
	}
	if !issued || bound.Report != nil && bound.Report.ObjectID != id {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if upstream {
		read, err := runEntryCommand(
			ctx,
			resume.commands,
			runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 1024,
				Args: []string{"network", "inspect", "--format", "{{len .Containers}}", id}},
		)
		defer clear(read.Stdout)
		if err != nil || strings.TrimSpace(string(read.Stdout)) != "0" {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
	}
	raw, err := runEntryCommand(ctx, resume.commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 1024,
		Args: []string{device, "inspect", "--format", creation, id}})
	defer clear(raw.Stdout)
	if err != nil {
		return zero, err
	}
	// A bare Docker template can render a network timestamp using the Go
	// display format. JSON retains the timestamp used by the network API.
	var createdAt time.Time
	err = json.Unmarshal(raw.Stdout, &createdAt)
	minimum := bound.Grant.AdmittedAt
	if !upstream {
		// Docker renders volume creation timestamps with second precision.
		minimum = minimum.Truncate(time.Second)
	}
	if err != nil || createdAt.Before(minimum) || !createdAt.Before(bound.Grant.ExpiresAt) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	return adoptionCompensationState{id: id}, nil
}

func (resume *adoptionCompensation) requireExactUpstreamAbsent(ctx context.Context) error {
	list, err := runEntryCommand(ctx, resume.commands, runner.RunCmdOpts{Name: DockerExecutable, Args: []string{
		"network", "ls", "--no-trunc", "--filter", "id=" + resume.runtime.upstreamID, "--format", "{{.ID}}",
	}})
	defer clear(list.Stdout)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(list.Stdout)) != "" {
		return invalidManagedPostgresAdoptionCustody()
	}
	return ctx.Err()
}

func (resume *adoptionCompensation) observeStage(ctx context.Context,
	grant executionplan.ManagedPostgresAdoptionCompensationGrant,
) (executionplan.ManagedPostgresAdoptionCompensationReport, error) {
	var zero executionplan.ManagedPostgresAdoptionCompensationReport
	step := grant.Action.Action
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		var state adoptionCompensationState
		var err error
		if step == executionplan.ManagedPostgresAdoptionStartIncumbent {
			state, err = resume.readIncumbent(ctx, grant)
		} else {
			state, err = resume.readStage(ctx, step)
		}
		if err != nil {
			return zero, err
		}
		settled := state.settled(step)
		if settled && step == executionplan.ManagedPostgresAdoptionStartIncumbent {
			_, _, err := resume.readIncumbentSQL(ctx, state)
			settled = err == nil
		}
		if settled {
			object := state.id
			if state.absent {
				object = grant.Action.ObjectID
			}
			report := executionplan.ManagedPostgresAdoptionCompensationReport{
				Action: grant.Action, GrantRevision: grant.Revision, ObjectID: object, StartedAt: state.startedAt,
				ObservedAt: time.Now().
					UTC(),
				Absent: state.absent, Stopped: state.stopped, RestartDisabled: state.disabled,
			}
			if !validAdoptionCompensationReport(report) || !report.ObservedAt.Before(resume.input.Attempt.Deadline) {
				return zero, invalidManagedPostgresAdoptionCustody()
			}
			return report, nil
		}
		if !grant.Fresh || step != executionplan.ManagedPostgresAdoptionStopPrimary &&
			step != executionplan.ManagedPostgresAdoptionStopProxy && step != executionplan.ManagedPostgresAdoptionStartIncumbent {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-ticker.C:
		}
	}
}
