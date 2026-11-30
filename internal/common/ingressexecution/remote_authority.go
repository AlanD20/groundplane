package ingressexecution

import (
	"bytes"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumRemoteAuthorityBytes = 256 << 10

// RemoteAuthority seals the exact approved Agent process, observation request,
// and selected relay results for a remote listener publication.
type RemoteAuthority struct {
	ExecutorGeneration uint64   `json:"executor_generation"`
	ProcessGeneration  [16]byte `json:"process_generation"`
	Request            []byte   `json:"request"`
	Expected           []byte   `json:"expected"`
}

func NewRemoteAuthority(
	executorGeneration uint64, process [16]byte, request *agentpb.ObservePublicIngress,
	expected *agentpb.PublicIngressObservation,
) (*RemoteAuthority, error) {
	if request == nil || expected == nil ||
		proto.Size(request)+proto.Size(expected) > maximumRemoteAuthorityBytes-128 ||
		executionplan.RejectUnknown(request) != nil ||
		executionplan.RejectUnknown(expected) != nil {
		return nil, invalidRemoteAuthority()
	}
	options := proto.MarshalOptions{Deterministic: true}
	query, err := options.Marshal(request)
	if err != nil {
		return nil, invalidRemoteAuthority()
	}
	reply, err := options.Marshal(expected)
	if err != nil {
		return nil, invalidRemoteAuthority()
	}
	authority := &RemoteAuthority{
		ExecutorGeneration: executorGeneration, ProcessGeneration: process,
		Request: query, Expected: append([]byte(nil), reply...),
	}
	if _, _, err := authority.Open(); err != nil {
		return nil, err
	}
	return authority, nil
}

func (authority *RemoteAuthority) Clone() *RemoteAuthority {
	if authority == nil {
		return nil
	}
	next := *authority
	next.Request = slices.Clone(authority.Request)
	next.Expected = slices.Clone(authority.Expected)
	return &next
}

func (authority *RemoteAuthority) Open() (*agentpb.ObservePublicIngress, *agentpb.PublicIngressObservation, error) {
	if authority == nil || authority.ExecutorGeneration == 0 || authority.ProcessGeneration == [16]byte{} ||
		len(
			authority.Request,
		) == 0 || len(authority.Request)+len(authority.Expected) > maximumRemoteAuthorityBytes-128 ||
		len(authority.Expected) == 0 && authority.Expected != nil {
		return nil, nil, invalidRemoteAuthority()
	}
	request := &agentpb.ObservePublicIngress{}
	expected := &agentpb.PublicIngressObservation{}
	if !readCanonicalRemoteAuthority(authority.Request, request) ||
		!readCanonicalRemoteAuthority(authority.Expected, expected) ||
		expected.Unavailable ||
		len(request.Addresses) == 0 ||
		len(request.Addresses) > 16 ||
		len(request.Routes) > 6 ||
		len(request.Routes) != len(expected.Endpoints) ||
		!(remotehost.Identity{HostID: request.HostId, AgentID: request.AgentId, Generation: request.EnrollmentGeneration}).Valid() ||
		!validHex(request.PolicySha256) {
		return nil, nil, invalidRemoteAuthority()
	}
	for index, route := range request.Routes {
		endpoint := expected.Endpoints[index]
		if route == nil || endpoint == nil || route.ExecutorGeneration != authority.ExecutorGeneration ||
			endpoint.RouteId != route.RouteId || !PublicIngressEndpointMatches(route, endpoint.Address) {
			return nil, nil, invalidRemoteAuthority()
		}
		if route.Router != nil {
			router, err := ReadPublicIngressRouter(request.HostId, route.GetTarget().GetEnvironmentId(), route.Router)
			if err != nil || router.ManagedServiceID == route.GetTarget().GetServiceId() {
				return nil, nil, invalidRemoteAuthority()
			}
		}
	}
	return request, expected, nil
}

func (authority *RemoteAuthority) ValidateFor(plan Plan) error {
	if plan.Withdraw && (plan.Predecessor == nil || plan.Predecessor.Digest == WithdrawalDigest) {
		return invalidRemoteAuthority()
	}
	return authority.ValidatePublication(plan.HostID, plan.Addresses, plan.Withdraw, plan.PrivateEdge != nil)
}

func (authority *RemoteAuthority) ValidatePublication(
	hostID string,
	addresses []netip.Addr,
	withdraw, private bool,
) error {
	if private {
		return invalidRemoteAuthority()
	}
	query, _, err := authority.Open()
	if err != nil {
		return err
	}
	if query.HostId != hostID || len(query.Addresses) != len(addresses) || withdraw && len(query.Routes) != 0 {
		return invalidRemoteAuthority()
	}
	for index, address := range addresses {
		if query.Addresses[index] != address.String() {
			return invalidRemoteAuthority()
		}
	}
	return nil
}

func readCanonicalRemoteAuthority(raw []byte, target proto.Message) bool {
	if proto.Unmarshal(raw, target) != nil || executionplan.RejectUnknown(target) != nil {
		return false
	}
	reencoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(target)
	return err == nil && bytes.Equal(raw, reencoded)
}

func encodeRemoteAuthority(authority *RemoteAuthority) (*agentpb.PublicIngressRemoteAuthority, error) {
	if authority == nil {
		return nil, nil
	}
	query, expected, err := authority.Open()
	if err != nil {
		return nil, err
	}
	return &agentpb.PublicIngressRemoteAuthority{
		ExecutorGeneration: authority.ExecutorGeneration,
		ProcessGeneration:  slices.Clone(authority.ProcessGeneration[:]),
		Request:            query,
		Expected:           expected,
	}, nil
}

func decodeRemoteAuthority(message *agentpb.PublicIngressRemoteAuthority) (*RemoteAuthority, error) {
	if message == nil {
		return nil, nil
	}
	if process := message.ProcessGeneration; len(process) != 16 || executionplan.RejectUnknown(message) != nil {
		return nil, invalidRemoteAuthority()
	}
	return NewRemoteAuthority(
		message.ExecutorGeneration,
		[16]byte(message.ProcessGeneration),
		message.Request,
		message.Expected,
	)
}

func invalidRemoteAuthority() error {
	return errs.New(errs.KindValidationFailed, "remote ingress assignment requires exact Host observation authority")
}
