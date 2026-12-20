package backingservices

import (
	"encoding/hex"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func (chain managedAdoptionRuntimeChain) expectedAction(basis managedAdoptionFenceBasis, slot int,
) executionplan.ManagedPostgresAdoptionRuntimeAction {
	attempt := basis.View.Attempt.Attempt
	action := managedAdoptionRuntimeActions[slot]
	result := executionplan.ManagedPostgresAdoptionRuntimeAction{
		AttemptID: attempt.ID, WorkInput: attempt.Input, Approved: basis.Approved,
		FenceRevision: chain.fence.ReceiptRevision, FenceEvidence: chain.fence.Proof,
		PreviousRevision: chain.revision, PreviousEvidence: chain.proof, Action: action, Target: chain.runtime.PrimaryServiceID,
	}
	switch action {
	case executionplan.ManagedPostgresAdoptionCreateUpstream:
		result.Target = basis.Reservation.plan.UpstreamNetworkID
	case executionplan.ManagedPostgresAdoptionCreateProxy:
		result.Target = chain.runtime.ProxyServiceID
	case executionplan.ManagedPostgresAdoptionStartProxy, executionplan.ManagedPostgresAdoptionEnableProxyRestart:
		result.Target = chain.runtime.ProxyServiceID
		result.DockerID = chain.report(executionplan.ManagedPostgresAdoptionCreateProxy).ObjectID
	case executionplan.ManagedPostgresAdoptionStartPrimary, executionplan.ManagedPostgresAdoptionEnablePrimaryRestart:
		result.DockerID = chain.report(executionplan.ManagedPostgresAdoptionCreatePrimary).ObjectID
	}
	return result
}

func (chain managedAdoptionRuntimeChain) report(action executionplan.ManagedPostgresAdoptionRuntimeActionKind,
) executionplan.ManagedPostgresAdoptionRuntimeReport {
	return chain.stages[slices.Index(managedAdoptionRuntimeActions[:], action)].receipt.Report
}

func (chain managedAdoptionRuntimeChain) validReport(basis managedAdoptionFenceBasis, slot int,
	report executionplan.ManagedPostgresAdoptionRuntimeReport, at time.Time,
) bool {
	stage := chain.stages[slot]
	if stage.admissionRevision == 0 || report.Action != stage.admission.Action ||
		report.GrantRevision != stage.admissionRevision ||
		!recordcodec.IsCanonicalUTC(at) ||
		!recordcodec.IsCanonicalUTC(report.ObservedAt) ||
		report.ObservedAt.After(at) ||
		report.ObservedAt.Before(stage.admission.AdmittedAt) ||
		!report.ObservedAt.Before(stage.admission.ExpiresAt) ||
		at.Sub(report.ObservedAt) > 30*time.Second {
		return false
	}
	switch report.Action.Action {
	case executionplan.ManagedPostgresAdoptionCreateSocket:
		socket := postgres16protocol.SocketVolume{
			EnvironmentID: basis.View.Work.Task.Task.Scope.EnvironmentID,
			ServiceID:     chain.runtime.PrimaryServiceID,
		}
		return report.ObjectID == socket.DockerName() && report.StartedAt.IsZero()
	case executionplan.ManagedPostgresAdoptionStartPrimary, executionplan.ManagedPostgresAdoptionStartProxy:
		return report.ObjectID == report.Action.DockerID && recordcodec.IsCanonicalUTC(report.StartedAt) &&
			!report.StartedAt.Before(stage.admission.AdmittedAt) && !report.StartedAt.After(report.ObservedAt)
	case executionplan.ManagedPostgresAdoptionEnablePrimaryRestart:
		return report.ObjectID == report.Action.DockerID && recordcodec.IsCanonicalUTC(report.StartedAt) &&
			report.StartedAt.Equal(chain.report(executionplan.ManagedPostgresAdoptionStartPrimary).StartedAt)
	case executionplan.ManagedPostgresAdoptionEnableProxyRestart:
		return report.ObjectID == report.Action.DockerID && recordcodec.IsCanonicalUTC(report.StartedAt) &&
			report.StartedAt.Equal(chain.report(executionplan.ManagedPostgresAdoptionStartProxy).StartedAt)
	default:
		return chain.validNewDockerIdentity(report.ObjectID) && report.StartedAt.IsZero()
	}
}

func (chain managedAdoptionRuntimeChain) validNewDockerIdentity(id string) bool {
	if len(id) != 64 || strings.ToLower(id) != id || strings.TrimLeft(id, "0") == "" {
		return false
	}
	if _, err := hex.DecodeString(id); err != nil {
		return false
	}
	fence := chain.fence.Receipt.Report
	if id == fence.ContainerID || id == fence.ConsumerDockerID {
		return false
	}
	for _, stage := range chain.stages {
		if id == stage.receipt.Report.ObjectID {
			return false
		}
	}
	return true
}
