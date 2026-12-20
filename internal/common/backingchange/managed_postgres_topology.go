package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const ManagedPostgresPort uint16 = 5432

func ManagedPostgresCandidateIDs(planID string) (serviceID, releaseID string, err error) {
	at, err := ids.Timestamp(ids.KindPlan, planID)
	if err != nil {
		return "", "", err
	}
	return ids.DeriveAt(ids.KindService, at, planID, "managed-postgres-candidate"),
		ids.DeriveAt(ids.KindDeployment, at, planID, "managed-postgres-candidate-release"), nil
}

// ManagedPostgresTopology is the installed current generation of a private
// listener and owned upstream network. SpareIP is the allocated, currently
// vacant candidate address on that bridge. No consumer port is published on
// the host.
type ManagedPostgresTopology struct {
	ServiceID               string                       `json:"service_id"`
	OwnerHeadRevision       int64                        `json:"owner_head_revision"`
	RenderGeneration        uint64                       `json:"render_generation"`
	HostID                  string                       `json:"host_id"`
	Proxy                   ManagedEndpointProxy         `json:"proxy"`
	Primary                 FenceTarget                  `json:"primary"`
	PrimaryStorage          PostgresStorageIdentity      `json:"primary_storage"`
	PrimaryArtifactID       string                       `json:"primary_artifact_id"`
	PrimaryArtifactSHA256   string                       `json:"primary_artifact_sha256"`
	PrimaryEndpointID       string                       `json:"primary_endpoint_id"`
	ConsumerNetwork         ManagedEndpointNetwork       `json:"consumer_network"`
	ConsumerEndpointID      string                       `json:"consumer_endpoint_id"`
	ConsumerIP              netip.Addr                   `json:"consumer_ip"`
	UpstreamNetwork         ManagedEndpointNetwork       `json:"upstream_network"`
	UpstreamSubnet          netip.Prefix                 `json:"upstream_subnet"`
	ProxyUpstreamEndpointID string                       `json:"proxy_upstream_endpoint_id"`
	ProxyUpstreamIP         netip.Addr                   `json:"proxy_upstream_ip"`
	SpareIP                 netip.Addr                   `json:"spare_ip"`
	Route                   backingendpoint.ManagedRoute `json:"route"`
	Port                    uint16                       `json:"port"`
	ConfigSHA256            string                       `json:"config_sha256"`
	ObservedAt              time.Time                    `json:"observed_at"`
}

// CaptureManagedPostgresInstallationEvidence is called with the authenticated
// native observation of an installed topology. It checks Envoy's complete
// live and restart configuration against the single private PostgreSQL map.
// The owner must independently attest the exact containers, address allocation
// and owned bridge before supplying them here.
func CaptureManagedPostgresInstallationEvidence(
	topology ManagedPostgresTopology,
	inputID string,
	envoyReadback []byte,
) (
	workexecution.Input, error,
) {
	reference, err := topology.Reference(inputID)
	if err != nil {
		return workexecution.Input{}, err
	}
	digest, _ := hex.DecodeString(topology.ConfigSHA256)
	converged, err := serviceproxy.VerifyEnvoyObservation(envoyReadback, digest)
	if err != nil || !converged {
		return workexecution.Input{}, invalidManagedPostgresInstallation()
	}
	return reference, nil
}

func (topology ManagedPostgresTopology) Reference(inputID string) (workexecution.Input, error) {
	if ids.Validate(ids.KindPlan, inputID) != nil || topology.Validate() != nil ||
		!managedPostgresInstant(topology.ObservedAt) ||
		topology.ObservedAt.Before(topology.Proxy.StartedAt) || topology.ObservedAt.Before(topology.Primary.StartedAt) {
		return workexecution.Input{}, invalidManagedPostgresInstallation()
	}
	raw, err := json.Marshal(topology)
	if err != nil {
		return workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	reference := sha256.Sum256(append([]byte("groundplane-managed-postgres-topology-v1\n"), raw...))
	return workexecution.Input{ID: inputID, SHA256: hex.EncodeToString(reference[:])}, nil
}

// Validate checks the installed identity and exact private TCP map. Its
// observation time is added by the Agent after the physical checks.
func (topology ManagedPostgresTopology) Validate() error {
	proxy, primary, route := topology.Proxy, topology.Primary, topology.Route
	network, consumer := topology.UpstreamNetwork, topology.ConsumerNetwork
	addresses := []netip.Addr{topology.ProxyUpstreamIP, route.Upstream, topology.SpareIP}
	if topology.Port != ManagedPostgresPort || topology.OwnerHeadRevision <= 0 ||
		topology.RenderGeneration < primary.RenderGeneration || topology.RenderGeneration < proxy.RenderGeneration ||
		topology.RenderGeneration >= 1<<53-1 ||
		ids.Validate(ids.KindHost, topology.HostID) != nil || primary.Engine != Postgres || primary.Validate() != nil ||
		!topology.PrimaryStorage.Valid() || ids.Validate(ids.KindConfig, topology.PrimaryArtifactID) != nil ||
		!validFenceDigest(
			topology.PrimaryArtifactSHA256,
		) || proxy.ServiceID == primary.ServiceID || proxy.ContainerID == primary.ContainerID ||
		ids.Validate(
			ids.KindService,
			proxy.ServiceID,
		) != nil || proxy.ComposeName != "gp-db-proxy-"+strings.ToLower(proxy.ServiceID) ||
		primary.ComposeName != "gp-db-instance-"+strings.ToLower(
			primary.ServiceID,
		) || !managedPostgresDockerID(proxy.ContainerID) ||
		!workloadimage.LocalIDValid(
			proxy.ImageID,
		) || ids.Validate(ids.KindPlan, proxy.AppliedPlanID) != nil || proxy.RenderGeneration == 0 ||
		!managedPostgresNetwork(
			network,
		) || !managedPostgresNetwork(consumer) || network.ID == consumer.ID || network.DockerID == consumer.DockerID ||
		ids.Validate(
			ids.KindService,
			topology.ServiceID,
		) != nil || topology.ServiceID == primary.ServiceID || topology.ServiceID == proxy.ServiceID ||
		!managedPostgresDockerID(
			topology.ConsumerEndpointID,
		) || !managedPostgresDockerID(topology.ProxyUpstreamEndpointID) ||
		!managedPostgresDockerID(
			topology.PrimaryEndpointID,
		) || topology.ConsumerEndpointID == topology.ProxyUpstreamEndpointID ||
		topology.ConsumerEndpointID == topology.PrimaryEndpointID || topology.ProxyUpstreamEndpointID == topology.PrimaryEndpointID ||
		!topology.ConsumerIP.Is4() || !topology.ConsumerIP.IsPrivate() || topology.UpstreamSubnet.Contains(topology.ConsumerIP) ||
		!topology.UpstreamSubnet.IsValid() || topology.UpstreamSubnet != topology.UpstreamSubnet.Masked() ||
		!topology.UpstreamSubnet.Addr().Is4() || !topology.UpstreamSubnet.Addr().IsPrivate() ||
		!managedPostgresAddresses(topology.UpstreamSubnet, addresses) ||
		!managedPostgresInstant(proxy.StartedAt) || !managedPostgresInstant(primary.StartedAt) {
		return invalidManagedPostgresInstallation()
	}
	manifest, err := backingendpoint.RenderManagedProxy(
		route.ReleaseID,
		route.Generation,
		topology.Port,
		route.Upstream,
	)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(manifest)
	if topology.ConfigSHA256 != hex.EncodeToString(digest[:]) {
		return invalidManagedPostgresInstallation()
	}
	return nil
}

func managedPostgresAddresses(subnet netip.Prefix, values []netip.Addr) bool {
	for i, value := range values {
		if !value.Is4() || !value.IsPrivate() || value == subnet.Addr().Next() ||
			ipam.ValidateUsableIPv4(subnet, value) != nil || slices.Contains(values[:i], value) {
			return false
		}
	}
	return true
}

func managedPostgresNetwork(network ManagedEndpointNetwork) bool {
	return ids.Validate(ids.KindNetwork, network.ID) == nil && managedPostgresDockerID(network.DockerID)
}

func managedPostgresDockerID(value string) bool { return workloadimage.LocalIDValid("sha256:" + value) }

func managedPostgresInstant(value time.Time) bool {
	return value.Location() == time.UTC && value.UnixNano() > 0 && value.Equal(time.Unix(0, value.UnixNano()))
}

func invalidManagedPostgresInstallation() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL requires its exact installed proxy, private bridge and active primary",
	)
}
