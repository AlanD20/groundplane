package backingchange

import (
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/composekey"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedEndpointProxy struct {
	ContainerID      string    `json:"container_id"`
	ImageID          string    `json:"image_id"`
	StartedAt        time.Time `json:"started_at"`
	ServiceID        string    `json:"service_id"`
	ComposeName      string    `json:"compose_name"`
	AppliedPlanID    string    `json:"applied_plan_id"`
	RenderGeneration uint64    `json:"render_generation"`
}

type ManagedEndpointNetwork struct {
	ID       string `json:"id"`
	DockerID string `json:"docker_id"`
}

type ManagedEndpointAuthority struct {
	Plan                      workexecution.Input               `json:"plan"`
	HostID                    string                            `json:"host_id"`
	Original                  RuntimeGeneration                 `json:"original"`
	OriginalVolumeKey         string                            `json:"original_volume_key"`
	OriginalAbsence           workexecution.Input               `json:"original_absence,omitzero"`
	CandidateInput            workexecution.Input               `json:"candidate_input"`
	CandidateVolumeID         string                            `json:"candidate_volume_id"`
	CandidateServiceID        string                            `json:"candidate_service_id"`
	CandidateComposeName      string                            `json:"candidate_compose_name"`
	CandidateRenderGeneration uint64                            `json:"candidate_render_generation"`
	Proxy                     ManagedEndpointProxy              `json:"proxy"`
	ConsumerNetwork           ManagedEndpointNetwork            `json:"consumer_network"`
	ConsumerEndpointID        string                            `json:"consumer_endpoint_id"`
	ConsumerIP                netip.Addr                        `json:"consumer_ip"`
	UpstreamNetwork           ManagedEndpointNetwork            `json:"upstream_network"`
	Transition                backingendpoint.ManagedTransition `json:"transition"`
}

// Reference seals the reviewed route and the physical identity of the private
// listener independently of the persistence or transport envelope.
func (authority ManagedEndpointAuthority) Reference(plan Plan) (workexecution.Input, error) {
	reference, err := plan.Reference()
	var absence workexecution.Input
	if plan.PriorAbsence != nil {
		absence = *plan.PriorAbsence
	}
	transition, proxy := authority.Transition, authority.Proxy
	if err != nil || plan.Mode != Managed || authority.Plan != reference ||
		authority.Original != originalGeneration(plan) ||
		!validManagedOriginalVolumeKey(plan, authority.OriginalVolumeKey) ||
		authority.OriginalAbsence != absence ||
		authority.CandidateInput != plan.CandidateInput ||
		authority.CandidateVolumeID != plan.CandidateVolume ||
		ids.Validate(ids.KindHost, authority.HostID) != nil ||
		transition.ServiceID != plan.Service ||
		transition.Before.Generation != plan.EndpointEpoch ||
		transition.After.Generation != plan.EndpointEpoch+1 ||
		ids.Validate(ids.KindService, proxy.ServiceID) != nil ||
		proxy.ServiceID == plan.Service ||
		!validManagedDockerID(proxy.ContainerID) ||
		!workloadimage.LocalIDValid(proxy.ImageID) ||
		proxy.StartedAt.IsZero() ||
		!validManagedComposeName(proxy.ComposeName) ||
		ids.Validate(ids.KindPlan, proxy.AppliedPlanID) != nil ||
		proxy.RenderGeneration == 0 ||
		proxy.RenderGeneration > maxExactEndpointEpoch ||
		ids.Validate(ids.KindService, authority.CandidateServiceID) != nil ||
		authority.CandidateServiceID == plan.Service ||
		authority.CandidateServiceID == proxy.ServiceID ||
		!validManagedComposeName(authority.CandidateComposeName) ||
		authority.CandidateComposeName == proxy.ComposeName ||
		authority.CandidateRenderGeneration == 0 ||
		authority.CandidateRenderGeneration > maxExactEndpointEpoch ||
		!authority.ConsumerIP.Is4() ||
		!authority.ConsumerIP.IsPrivate() ||
		authority.ConsumerIP == transition.Before.Upstream ||
		authority.ConsumerIP == transition.After.Upstream ||
		!validManagedDockerID(authority.ConsumerEndpointID) ||
		!authority.ConsumerNetwork.valid() ||
		!authority.UpstreamNetwork.valid() ||
		authority.ConsumerNetwork.ID == authority.UpstreamNetwork.ID ||
		authority.ConsumerNetwork.DockerID == authority.UpstreamNetwork.DockerID {
		return workexecution.Input{}, errs.New(
			errs.KindStateConflict,
			"Managed endpoint authority differs from the approved generations or stable proxy topology",
		)
	}
	if _, err := transition.Seal(); err != nil {
		return workexecution.Input{}, err
	}
	authority.Proxy.StartedAt = proxy.StartedAt.UTC()
	digest, err := rollbackDigest(authority)
	if err != nil {
		return workexecution.Input{}, err
	}
	return workexecution.Input{ID: authority.Plan.ID, SHA256: digest}, nil
}

func validManagedOriginalVolumeKey(plan Plan, key string) bool {
	if plan.PriorVolume == "" {
		return key == ""
	}
	return composekey.Validate(key) == nil && len(key) <= 255 && key != "." && key != ".." &&
		!strings.EqualFold(key, "db-"+plan.CandidateVolume)
}

func (network ManagedEndpointNetwork) valid() bool {
	return ids.Validate(ids.KindNetwork, network.ID) == nil && validManagedDockerID(network.DockerID)
}

func validManagedDockerID(value string) bool {
	return workloadimage.LocalIDValid("sha256:" + value)
}

func validManagedComposeName(value string) bool {
	return value != "" && len(value) <= 255 && strings.IndexFunc(value, func(r rune) bool {
		return !(r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '-' || r == '_' || r == '.')
	}) == -1
}

// ManagedEndpointAdmission is the committed Controller decision for one
// exact SwitchEndpoint mutation. A replay grants inspection only.
type ManagedEndpointAdmission struct {
	Authority      ManagedEndpointAuthority
	AuthorityInput workexecution.Input
	Effect         Effect
	GrantRevision  int64
	Revision       int64
	AdmittedAt     time.Time
	Replay         bool
}

type ManagedEndpointSwitchReport struct {
	GrantRevision    int64                              `json:"grant_revision"`
	DispatchRevision int64                              `json:"dispatch_revision"`
	Authority        workexecution.Input                `json:"authority"`
	Original         RuntimeGeneration                  `json:"original"`
	Candidate        RuntimeGeneration                  `json:"candidate"`
	Proxy            ManagedEndpointProxy               `json:"proxy"`
	Observation      backingendpoint.ManagedObservation `json:"observation"`
	ConfigSHA256     string                             `json:"config_sha256"`
	ObservedAt       time.Time                          `json:"observed_at"`
}
