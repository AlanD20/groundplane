package agentchannel

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// VerifyRemotePublicIngress asks the exact enrolled Agent process to run its
// local Host verifier. The caller owns the fixed-revision placement and policy
// guards and compares them when admitting the resulting plan.
func (r *Registry) VerifyRemotePublicIngress(
	ctx context.Context, enrolled remotehost.Identity, process [16]byte, policyDigest string,
	relay netip.AddrPort, request ingressexecution.NetworkRequest,
) (map[string]ingressexecution.NetworkEndpoint, error) {
	if !enrolled.Valid() || process == [16]byte{} {
		return nil, errs.New(
			errs.KindValidationFailed,
			"public ingress observation requires an exact enrolled Agent process",
		)
	}
	if !relay.IsValid() || !relay.Addr().Is4() || !relay.Addr().IsPrivate() ||
		relay.Port() != ingressexecution.RelayPort {
		return nil, errs.New(errs.KindValidationFailed, "public ingress observation requires an approved private relay")
	}
	query, err := serviceobservation.PublicIngressRequest(enrolled, policyDigest, request)
	if err != nil {
		return nil, err
	}
	result, err := r.observeServices(ctx, enrolled.AgentID, enrolled.Generation, process, nil, query)
	if err != nil {
		return nil, err
	}
	endpoints, err := serviceobservation.ReadPublicIngressResult(query, result.GetPublicIngress())
	if err != nil {
		return nil, err
	}
	for _, endpoint := range endpoints {
		if endpoint.Relay != relay {
			return nil, observationUnavailable()
		}
	}
	return endpoints, nil
}
