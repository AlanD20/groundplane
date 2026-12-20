package composehelper

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func (resume *adoptionCompensation) openBoundary() error {
	input := resume.input
	forward := input.Runtime.Custody.Attempt
	want := resume.runtime.incumbent.plan.Preflight
	validFence := func(grant *executionplan.ManagedPostgresAdoptionFenceGrant,
		action executionplan.ManagedPostgresAdoptionFenceActionKind, previous int64,
	) bool {
		if grant == nil {
			return false
		}
		intent := grant.Action
		return grant.Revision > previous && grant.Revision <= input.BoundaryRevision &&
			intent.Action == action && intent.AttemptID == forward.ID && intent.WorkInput == forward.Input &&
			intent.Approved == input.Runtime.Custody.Approved && intent.Target == resume.runtime.incumbent.prior.Target &&
			intent.Storage == want.Storage && intent.ConsumerDockerID == want.ConsumerDockerID &&
			intent.EndpointID == want.ConsumerEndpointID && intent.PreviousRevision == previous &&
			!grant.AdmittedAt.Before(*forward.StartedAt) && grant.ExpiresAt.After(grant.AdmittedAt) &&
			!grant.ExpiresAt.After(forward.Deadline) && !grant.ExpiresAt.After(time.Now())
	}
	if !validFence(input.DisableGrant, executionplan.ManagedPostgresAdoptionDisableRestart, 0) ||
		input.ShutdownGrant != nil &&
			!validFence(
				input.ShutdownGrant,
				executionplan.ManagedPostgresAdoptionRequestShutdown,
				input.DisableGrant.Revision,
			) {
		return invalidManagedPostgresAdoptionCustody()
	}
	if input.Runtime.FenceRevision != 0 {
		if input.ShutdownGrant == nil || input.Runtime.FenceReport.DisableRevision != input.DisableGrant.Revision ||
			input.Runtime.FenceReport.ShutdownRevision != input.ShutdownGrant.Revision ||
			input.Runtime.FenceReport.FinishedAt.Before(input.ShutdownGrant.AdmittedAt) ||
			!input.Runtime.FenceReport.FinishedAt.Before(input.ShutdownGrant.ExpiresAt) ||
			resume.runtime.validateFence() != nil {
			return invalidManagedPostgresAdoptionCustody()
		}
	} else if input.Runtime.FenceReport != (executionplan.ManagedPostgresAdoptionFenceReport{}) ||
		input.Runtime.FenceEvidence != (workexecution.Input{}) || len(input.Boundary) != 0 {
		return invalidManagedPostgresAdoptionCustody()
	}
	steps := resume.runtime.steps()
	if len(input.Boundary) > len(steps) {
		return invalidManagedPostgresAdoptionCustody()
	}
	resume.boundaries = make(
		map[adoptionRuntimeStage]executionplan.ManagedPostgresAdoptionRuntimeBoundary,
		len(input.Boundary),
	)
	previous := input.Runtime.FenceRevision
	for index, boundary := range input.Boundary {
		grant, report := boundary.Grant, boundary.Report
		action := grant.Action
		expected := resume.runtime.action(steps[index], action.PreviousRevision, action.PreviousEvidence)
		if action != expected || action.PreviousEvidence.Validate() != nil ||
			action.PreviousEvidence.ID != forward.Input.ID ||
			action.PreviousRevision < previous ||
			grant.Revision <= action.PreviousRevision ||
			grant.Revision > input.BoundaryRevision ||
			grant.AdmittedAt.Before(input.Runtime.FenceReport.ObservedAt) ||
			!grant.ExpiresAt.After(grant.AdmittedAt) ||
			grant.ExpiresAt.After(forward.Deadline) ||
			grant.ExpiresAt.After(time.Now()) {
			return invalidManagedPostgresAdoptionCustody()
		}
		if report == nil {
			if index != len(input.Boundary)-1 {
				return invalidManagedPostgresAdoptionCustody()
			}
		} else {
			if report.Action != action || report.GrantRevision != grant.Revision || report.ObjectID == "" ||
				report.ObservedAt.Before(grant.AdmittedAt) || report.ObservedAt.After(*forward.FinishedAt) {
				return invalidManagedPostgresAdoptionCustody()
			}
			resume.runtime.accept(*report)
		}
		resume.boundaries[steps[index]] = boundary
		previous = grant.Revision
	}
	return resume.validateHistory()
}

func (resume *adoptionCompensation) validateHistory() error {
	input, steps := resume.input, adoptionCompensationSteps()
	if len(input.History) > len(steps) {
		return invalidManagedPostgresAdoptionCustody()
	}
	previous, evidence := input.BoundaryRevision, input.BoundaryEvidence
	for index, history := range input.History {
		grant, report := history.Grant, history.Report
		action := grant.Action
		if !resume.matchesCompensationAction(action, steps[index], previous, evidence) || grant.Fresh ||
			grant.Revision <= previous || grant.AdmittedAt.IsZero() || !grant.ExpiresAt.After(grant.AdmittedAt) ||
			action.AttemptID != input.Attempt.ID && grant.ExpiresAt.After(*input.Attempt.StartedAt) {
			return invalidManagedPostgresAdoptionCustody()
		}
		if report == nil {
			if index != len(input.History)-1 || history.Revision != 0 || history.Evidence != (workexecution.Input{}) {
				return invalidManagedPostgresAdoptionCustody()
			}
			continue
		}
		if report.Action != action || report.GrantRevision != grant.Revision || history.Revision <= grant.Revision ||
			history.Evidence.Validate() != nil || history.Evidence.ID != input.Attempt.Input.ID || history.Evidence == evidence ||
			!validAdoptionCompensationReport(*report) {
			return invalidManagedPostgresAdoptionCustody()
		}
		previous, evidence = history.Revision, history.Evidence
		if action.Action == executionplan.ManagedPostgresAdoptionStartIncumbent {
			resume.incumbentBoot = report.StartedAt
			resume.incumbentStartGrant = grant
		}
	}
	return nil
}

func (resume *adoptionCompensation) compensationTarget(step adoptionCompensationStage) string {
	switch step {
	case executionplan.ManagedPostgresAdoptionDisableProxyRestart, executionplan.ManagedPostgresAdoptionStopProxy,
		executionplan.ManagedPostgresAdoptionRemoveProxy:
		return resume.runtime.approved.ProxyServiceID
	case executionplan.ManagedPostgresAdoptionDisablePrimaryRestart, executionplan.ManagedPostgresAdoptionStopPrimary,
		executionplan.ManagedPostgresAdoptionRemovePrimary, executionplan.ManagedPostgresAdoptionRemoveSocket:
		return resume.runtime.approved.PrimaryServiceID
	case executionplan.ManagedPostgresAdoptionRemoveUpstream:
		return resume.runtime.incumbent.plan.UpstreamNetworkID
	default:
		return resume.runtime.incumbent.prior.Target.ServiceID
	}
}

func (resume *adoptionCompensation) matchesCompensationAction(
	action executionplan.ManagedPostgresAdoptionCompensationAction,
	step adoptionCompensationStage,
	previous int64,
	evidence workexecution.Input,
) bool {
	input := resume.input
	return ids.Validate(ids.KindAttempt, action.AttemptID) == nil && action.AttemptID != action.ForwardAttemptID &&
		action.ForwardAttemptID == input.Runtime.Custody.Attempt.ID && action.WorkInput == input.Attempt.Input &&
		action.Approved == input.Runtime.Custody.Approved && action.Action == step && action.Target == resume.compensationTarget(step) &&
		action.BoundaryRevision == input.BoundaryRevision && action.BoundaryEvidence == input.BoundaryEvidence &&
		action.PreviousRevision == previous && action.PreviousEvidence == evidence
}
