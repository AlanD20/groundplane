package ingressexecution

import (
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const FailureDiagnosticHeader = "gp-ingress-failure-diagnostic"
const FailureDiagnosticVersion = "1"

func EncodeFailureDiagnostic(
	result *agentpb.PublicIngressResultRequest,
	stage FailureStage,
) *agentpb.PublicIngressFailureDiagnostic {
	return &agentpb.PublicIngressFailureDiagnostic{Result: result, FailureStage: encodeFailureStage(stage)}
}

func DecodeFailureDiagnostic(message *agentpb.PublicIngressFailureDiagnostic, identity workexecution.Identity) (
	workexecution.Attempt, Report, error,
) {
	if !validMessage(message, 4200) {
		return workexecution.Attempt{}, Report{}, invalidTransport()
	}
	attempt, report, err := DecodeReport(message.GetResult(), identity)
	if err != nil {
		return workexecution.Attempt{}, Report{}, err
	}
	stage, known := decodeFailureStage(message.FailureStage)
	report.FailureStage = stage
	if !known || stage == "" || report.Validate() != nil ||
		report.Result == Restored && attempt.Direction != workexecution.Forward {
		return workexecution.Attempt{}, Report{}, invalidTransport()
	}
	return attempt, report, nil
}

func encodeFailureStage(stage FailureStage) agentpb.PublicIngressFailureStage {
	switch stage {
	case FailureListener:
		return agentpb.PublicIngressFailureStage_PUBLIC_INGRESS_FAILURE_STAGE_LISTENER
	case FailureTLS:
		return agentpb.PublicIngressFailureStage_PUBLIC_INGRESS_FAILURE_STAGE_TLS
	case FailureOrigin:
		return agentpb.PublicIngressFailureStage_PUBLIC_INGRESS_FAILURE_STAGE_ORIGIN
	default:
		return agentpb.PublicIngressFailureStage_PUBLIC_INGRESS_FAILURE_STAGE_UNSPECIFIED
	}
}

func decodeFailureStage(stage agentpb.PublicIngressFailureStage) (FailureStage, bool) {
	switch stage {
	case agentpb.PublicIngressFailureStage_PUBLIC_INGRESS_FAILURE_STAGE_UNSPECIFIED:
		return "", true
	case agentpb.PublicIngressFailureStage_PUBLIC_INGRESS_FAILURE_STAGE_LISTENER:
		return FailureListener, true
	case agentpb.PublicIngressFailureStage_PUBLIC_INGRESS_FAILURE_STAGE_TLS:
		return FailureTLS, true
	case agentpb.PublicIngressFailureStage_PUBLIC_INGRESS_FAILURE_STAGE_ORIGIN:
		return FailureOrigin, true
	default:
		return "", false
	}
}
