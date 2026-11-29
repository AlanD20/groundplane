package ingressexecution

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func EncodePrivateOriginAssignment(attempt workexecution.Attempt, plan PrivateOriginPlan) (
	*agentpb.PrivateOriginAssignment, error,
) {
	if err := ValidatePrivateOriginAssignment(attempt, plan); err != nil {
		return nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	routes := make([]*agentpb.PrivateOriginRoute, len(plan.Manifest.Routes))
	for index, route := range plan.Manifest.Routes {
		routes[index] = encodePrivateOriginRoute(route)
	}
	message := &agentpb.PrivateOriginAssignment{
		Attempt: identity,
		HostId:  plan.HostID, TaskId: plan.TaskID, EnvironmentId: plan.EnvironmentID,
		ServiceId: plan.ServiceID, ReleaseId: plan.ReleaseID,
		Previous: &agentpb.PrivateEdgeObservation{
			Generation: plan.Previous.Generation,
			Digest:     plan.Previous.Digest,
		},
		Manifest:      &agentpb.PrivateOriginManifest{Generation: plan.Manifest.Generation, Routes: routes},
		OriginAddress: plan.OriginAddress.String(), OriginName: plan.OriginName,
		OriginSpki: append([]byte(nil), plan.OriginSPKI[:]...), Added: encodePrivateOriginRoute(plan.Added),
		PreviousRuntimeId: plan.PreviousRuntimeID,
	}
	if !validMessage(message, MaximumPrivateOriginBytes+4096) {
		return nil, invalidTransport()
	}
	return message, nil
}

func DecodePrivateOriginAssignment(message *agentpb.PrivateOriginAssignment, identity workexecution.Identity,
) (workexecution.Attempt, PrivateOriginPlan, error) {
	var emptyAttempt workexecution.Attempt
	var emptyPlan PrivateOriginPlan
	if !validMessage(message, MaximumPrivateOriginBytes+4096) || message.Previous == nil || message.Manifest == nil ||
		len(message.OriginSpki) != 32 || len(message.Manifest.Routes) > MaximumPrivateOriginRoutes {
		return emptyAttempt, emptyPlan, invalidTransport()
	}
	attempt, err := workexecution.DecodeAgentAttempt(message.Attempt, identity)
	if err != nil {
		return emptyAttempt, emptyPlan, err
	}
	originAddress, validOrigin := privateEdgeWireAddress(message.OriginAddress)
	if !validOrigin {
		return emptyAttempt, emptyPlan, invalidTransport()
	}
	added, err := decodePrivateOriginRoute(message.Added)
	if err != nil {
		return emptyAttempt, emptyPlan, err
	}
	routes := make([]PrivateOriginRoute, len(message.Manifest.Routes))
	for index, wire := range message.Manifest.Routes {
		routes[index], err = decodePrivateOriginRoute(wire)
		if err != nil {
			return emptyAttempt, emptyPlan, err
		}
	}
	plan := PrivateOriginPlan{
		HostID: message.HostId, TaskID: message.TaskId, EnvironmentID: message.EnvironmentId,
		ServiceID: message.ServiceId, ReleaseID: message.ReleaseId,
		Previous:      PrivateEdgeObservation{Generation: message.Previous.Generation, Digest: message.Previous.Digest},
		Manifest:      PrivateOriginManifest{Generation: message.Manifest.Generation, Routes: routes},
		OriginAddress: originAddress, OriginName: message.OriginName, OriginSPKI: [32]byte(message.OriginSpki), Added: added,
		PreviousRuntimeID: message.PreviousRuntimeId,
	}
	if err := ValidatePrivateOriginAssignment(attempt, plan); err != nil {
		return emptyAttempt, emptyPlan, err
	}
	return attempt, plan, nil
}

func encodePrivateOriginRoute(route PrivateOriginRoute) *agentpb.PrivateOriginRoute {
	return &agentpb.PrivateOriginRoute{
		Token: append([]byte(nil), route.Token[:]...), Revision: route.Revision, Host: route.Host,
		Path: route.Path, ReleaseId: route.ReleaseID, ProxyDigest: route.ProxyDigest,
		Workload: route.Workload.String(), Serving: route.Serving,
	}
}

func decodePrivateOriginRoute(message *agentpb.PrivateOriginRoute) (PrivateOriginRoute, error) {
	if message == nil || len(message.Token) != 32 {
		return PrivateOriginRoute{}, invalidTransport()
	}
	workload, valid := privateEdgeWireAddress(message.Workload)
	if !valid {
		return PrivateOriginRoute{}, invalidTransport()
	}
	return PrivateOriginRoute{
		Token: [32]byte(message.Token), Revision: message.Revision, Host: message.Host,
		Path: message.Path, ReleaseID: message.ReleaseId, ProxyDigest: message.ProxyDigest,
		Workload: workload, Serving: message.Serving,
	}, nil
}

func EncodePrivateOriginReport(attempt workexecution.Attempt, report PrivateOriginReport) (
	*agentpb.PrivateOriginResultRequest, error,
) {
	if err := report.Validate(); err != nil {
		return nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	message := &agentpb.PrivateOriginResultRequest{Attempt: identity, RuntimeId: report.RuntimeID}
	switch report.Result {
	case Applied:
		message.Outcome = agentpb.PublicIngressOutcome_PUBLIC_INGRESS_OUTCOME_APPLIED
	case Restored:
		message.Outcome = agentpb.PublicIngressOutcome_PUBLIC_INGRESS_OUTCOME_RESTORED
	case Uncertain:
		message.Outcome = agentpb.PublicIngressOutcome_PUBLIC_INGRESS_OUTCOME_UNCERTAIN
	default:
		return nil, invalidTransport()
	}
	if report.Observation != nil {
		message.Observation = &agentpb.PrivateEdgeObservation{
			Generation: report.Observation.Generation, Digest: report.Observation.Digest,
		}
	}
	return message, nil
}

func DecodePrivateOriginReport(message *agentpb.PrivateOriginResultRequest, identity workexecution.Identity,
) (workexecution.Attempt, PrivateOriginReport, error) {
	if !validMessage(message, 4096) {
		return workexecution.Attempt{}, PrivateOriginReport{}, invalidTransport()
	}
	attempt, err := workexecution.DecodeAgentAttempt(message.Attempt, identity)
	if err != nil {
		return workexecution.Attempt{}, PrivateOriginReport{}, err
	}
	report := PrivateOriginReport{RuntimeID: message.RuntimeId}
	switch message.Outcome {
	case agentpb.PublicIngressOutcome_PUBLIC_INGRESS_OUTCOME_APPLIED:
		report.Result = Applied
	case agentpb.PublicIngressOutcome_PUBLIC_INGRESS_OUTCOME_RESTORED:
		report.Result = Restored
	case agentpb.PublicIngressOutcome_PUBLIC_INGRESS_OUTCOME_UNCERTAIN:
		report.Result = Uncertain
	default:
		return workexecution.Attempt{}, PrivateOriginReport{}, invalidTransport()
	}
	if message.Observation != nil {
		report.Observation = &PrivateEdgeObservation{
			Generation: message.Observation.Generation, Digest: message.Observation.Digest,
		}
	}
	if err := report.Validate(); err != nil {
		return workexecution.Attempt{}, PrivateOriginReport{}, err
	}
	return attempt, report, nil
}

func EncodePrivateOriginAcknowledgement(attempt workexecution.Attempt) (*agentpb.PrivateOriginResultAck, error) {
	ack, err := EncodeAcknowledgement(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.PrivateOriginResultAck{
		Attempt: ack.Attempt, Evidence: ack.Evidence, Outcome: ack.Outcome,
		StartedAt: ack.StartedAt, FinishedAt: ack.FinishedAt,
	}, nil
}

// PrivateOriginResultReference binds settlement to the exact report from this attempt.
func PrivateOriginResultReference(
	attempt workexecution.Attempt,
	report PrivateOriginReport,
) (workexecution.Input, error) {
	if err := attempt.Validate(); err != nil {
		return workexecution.Input{}, err
	}
	if err := report.Validate(); err != nil {
		return workexecution.Input{}, err
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	sum := sha256.Sum256(raw)
	return workexecution.Input{
		ID:     ids.DeriveAt(ids.KindPlan, attempt.AssignedAt, attempt.ID, "private-origin-result"),
		SHA256: hex.EncodeToString(sum[:]),
	}, nil
}
