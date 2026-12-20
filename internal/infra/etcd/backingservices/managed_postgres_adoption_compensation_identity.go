package backingservices

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func (chain managedAdoptionCompensationChain) validAction(basis managedAdoptionCompensationBasis, slot int,
	action executionplan.ManagedPostgresAdoptionCompensationAction,
) bool {
	attempt := basis.View.Attempt.Attempt
	if action.AttemptID != attempt.ID || action.ForwardAttemptID != basis.Forward.ID ||
		action.WorkInput != attempt.Input ||
		action.Approved != basis.Approved ||
		action.BoundaryRevision != basis.BoundaryRevision ||
		action.BoundaryEvidence != basis.BoundaryRef ||
		action.PreviousRevision != chain.Revision ||
		action.PreviousEvidence != chain.Evidence ||
		action.Action != managedAdoptionCompensationActions[slot] ||
		!action.StartedAt.IsZero() && !recordcodec.IsCanonicalUTC(action.StartedAt) {
		return false
	}
	prior := basis.Reservation.prior.Predecessor.Target
	switch action.Action {
	case executionplan.ManagedPostgresAdoptionStartIncumbent:
		return action.Target == prior.ServiceID && action.ObjectID == prior.ContainerID &&
			action.StartedAt.Equal(prior.StartedAt)
	case executionplan.ManagedPostgresAdoptionRestoreIncumbentPolicy:
		start := chain.Stages[slot-1].Report
		return start != nil && action.Target == prior.ServiceID && action.ObjectID == prior.ContainerID &&
			action.StartedAt.Equal(start.StartedAt)
	}
	return chain.validPrivateAction(basis, slot, action)
}

func (chain managedAdoptionCompensationChain) validPrivateAction(basis managedAdoptionCompensationBasis, slot int,
	action executionplan.ManagedPostgresAdoptionCompensationAction,
) bool {
	plan := basis.Reservation.plan
	primary, _, err := backingchange.ManagedPostgresCandidateIDs(plan.Review.ID)
	at, idErr := ids.Timestamp(ids.KindPlan, plan.Review.ID)
	if err != nil || idErr != nil {
		return false
	}
	target, create, start := primary, executionplan.ManagedPostgresAdoptionCreatePrimary, executionplan.ManagedPostgresAdoptionStartPrimary
	switch action.Action {
	case executionplan.ManagedPostgresAdoptionDisableProxyRestart, executionplan.ManagedPostgresAdoptionStopProxy,
		executionplan.ManagedPostgresAdoptionRemoveProxy:
		target = ids.DeriveAt(ids.KindService, at, plan.Review.ID, "managed-postgres-adoption-proxy")
		create, start = executionplan.ManagedPostgresAdoptionCreateProxy, executionplan.ManagedPostgresAdoptionStartProxy
	case executionplan.ManagedPostgresAdoptionRemoveUpstream:
		target, create, start = plan.UpstreamNetworkID, executionplan.ManagedPostgresAdoptionCreateUpstream, ""
	case executionplan.ManagedPostgresAdoptionRemoveSocket:
		create, start = executionplan.ManagedPostgresAdoptionCreateSocket, ""
	}
	if action.Target != target {
		return false
	}
	created, started := compensationForwardObject(basis, create), compensationForwardObject(basis, start)
	if created.Grant.Revision == 0 {
		return action.ObjectID == "" && action.StartedAt.IsZero()
	}
	if create == executionplan.ManagedPostgresAdoptionCreateSocket {
		socket := postgres16protocol.SocketVolume{
			EnvironmentID: basis.Reservation.prior.Predecessor.Target.EnvironmentID,
			ServiceID:     target,
		}
		return action.StartedAt.IsZero() && (action.ObjectID == socket.DockerName() ||
			action.ObjectID == "" && created.Report == nil)
	}
	if created.Report != nil && action.ObjectID != created.Report.ObjectID ||
		action.ObjectID == basis.Reservation.prior.Predecessor.Target.ContainerID ||
		action.ObjectID == basis.Reservation.plan.Preflight.ConsumerDockerID {
		return false
	}
	if action.ObjectID != "" && !workloadimage.LocalIDValid("sha256:"+action.ObjectID) ||
		action.ObjectID == "" && !action.StartedAt.IsZero() {
		return false
	}
	if !chain.matchesAdoptedObject(basis, slot, action) {
		return false
	}
	if action.StartedAt.IsZero() {
		return true // Containers already absent or created and never started.
	}
	if started.Grant.Revision == 0 || action.StartedAt.Before(started.Grant.AdmittedAt) ||
		!action.StartedAt.Before(started.Grant.ExpiresAt) {
		return false
	}
	return started.Report == nil || action.StartedAt.Equal(started.Report.StartedAt)
}

func (chain managedAdoptionCompensationChain) matchesAdoptedObject(basis managedAdoptionCompensationBasis, slot int,
	action executionplan.ManagedPostgresAdoptionCompensationAction,
) bool {
	for _, step := range basis.Boundary.Runtime {
		if step.Report != nil && step.Report.ObjectID == action.ObjectID && step.Grant.Action.Target != action.Target {
			return false
		}
	}
	if slot == 0 {
		return true
	}
	previous := chain.Stages[slot-1].Report
	if previous == nil || previous.Action.Target != action.Target {
		return true
	}
	return previous.ObjectID == action.ObjectID &&
		(!previous.Absent || action.StartedAt.IsZero()) &&
		(action.StartedAt.IsZero() || action.StartedAt.Equal(previous.StartedAt))
}

func compensationForwardObject(
	basis managedAdoptionCompensationBasis,
	kind executionplan.ManagedPostgresAdoptionRuntimeActionKind,
) executionplan.ManagedPostgresAdoptionRuntimeBoundary {
	for _, step := range basis.Boundary.Runtime {
		if step.Grant.Action.Action == kind {
			return step
		}
	}
	return executionplan.ManagedPostgresAdoptionRuntimeBoundary{}
}

func (chain managedAdoptionCompensationChain) validReport(basis managedAdoptionCompensationBasis, slot int,
	report executionplan.ManagedPostgresAdoptionCompensationReport, at time.Time,
) bool {
	grant := chain.Stages[slot].Grant
	attempt := basis.View.Attempt.Attempt
	if grant.Revision == 0 || report.Action != grant.Action || report.GrantRevision != grant.Revision ||
		report.ObjectID != grant.Action.ObjectID || !recordcodec.IsCanonicalUTC(at) || !recordcodec.IsCanonicalUTC(report.ObservedAt) ||
		report.ObservedAt.Before(
			grant.AdmittedAt,
		) || report.ObservedAt.After(at) || at.Sub(report.ObservedAt) > 30*time.Second ||
		!report.ObservedAt.Before(attempt.Deadline) || !at.Before(attempt.Deadline) ||
		(!report.StartedAt.IsZero() && !recordcodec.IsCanonicalUTC(report.StartedAt)) {
		return false
	}
	if grant.Action.AttemptID != attempt.ID && (grant.Revision >= basis.TakeoverRevision ||
		report.ObservedAt.Before(grant.ExpiresAt) || report.ObservedAt.Before(*attempt.StartedAt)) {
		return false
	}
	if report.Absent {
		if !report.StartedAt.IsZero() || report.Stopped || report.RestartDisabled {
			return false
		}
	} else if report.ObjectID == "" || report.Action.Action != executionplan.ManagedPostgresAdoptionStartIncumbent &&
		!report.StartedAt.Equal(grant.Action.StartedAt) {
		return false
	}
	if !report.Absent && !chain.validPresentCompensationReport(basis, slot, report) {
		return false
	}
	switch report.Action.Action {
	case executionplan.ManagedPostgresAdoptionDisablePrimaryRestart,
		executionplan.ManagedPostgresAdoptionDisableProxyRestart:
		return report.Absent || report.RestartDisabled
	case executionplan.ManagedPostgresAdoptionStopProxy, executionplan.ManagedPostgresAdoptionStopPrimary:
		return report.Absent || report.Stopped && report.RestartDisabled
	case executionplan.ManagedPostgresAdoptionStartIncumbent:
		if report.Absent || report.Stopped || report.StartedAt.IsZero() || report.StartedAt.After(report.ObservedAt) {
			return false
		}
		if report.StartedAt.Equal(grant.Action.StartedAt) {
			return basis.Boundary.FenceRevision == 0
		}
		return basis.Boundary.Shutdown != nil && report.RestartDisabled &&
			report.StartedAt.After(grant.Action.StartedAt) &&
			!report.StartedAt.Before(grant.AdmittedAt) &&
			report.StartedAt.Before(grant.ExpiresAt)
	case executionplan.ManagedPostgresAdoptionRestoreIncumbentPolicy:
		policy := basis.Reservation.prior.Predecessor.Target.RestartPolicy
		return !report.Absent && !report.Stopped && report.RestartDisabled == (policy.Name == "no" || policy.Name == "")
	default:
		return report.Absent
	}
}

func (chain managedAdoptionCompensationChain) validPresentCompensationReport(
	basis managedAdoptionCompensationBasis,
	slot int,
	report executionplan.ManagedPostgresAdoptionCompensationReport,
) bool {
	if slot > 0 {
		previous := chain.Stages[slot-1].Report
		if previous != nil && previous.Action.Target == report.Action.Target && previous.Absent &&
			report.Action.Action != executionplan.ManagedPostgresAdoptionRemoveSocket {
			return false
		}
	}
	var start executionplan.ManagedPostgresAdoptionRuntimeActionKind
	switch report.Action.Action {
	case executionplan.ManagedPostgresAdoptionDisablePrimaryRestart, executionplan.ManagedPostgresAdoptionStopPrimary:
		start = executionplan.ManagedPostgresAdoptionStartPrimary
	case executionplan.ManagedPostgresAdoptionDisableProxyRestart, executionplan.ManagedPostgresAdoptionStopProxy:
		start = executionplan.ManagedPostgresAdoptionStartProxy
	default:
		return true
	}
	known := compensationForwardObject(basis, start).Report
	return known == nil || report.StartedAt.Equal(known.StartedAt)
}
