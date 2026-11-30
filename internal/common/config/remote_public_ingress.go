package config

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"os"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const remotePublicIngressCompanion = "remote-public-ingress"
const maximumRemoteIngressBindAddresses = 16

// RemotePublicIngressPolicy contains only the public properties approved by the
// Controller operator. Relay encryption or authentication keys have no field here.
type RemotePublicIngressPolicy struct {
	HostID       string       `yaml:"host_id" json:"host_id"`
	Addresses    []netip.Addr `yaml:"allowed_bind_addresses" json:"allowed_bind_addresses"`
	BridgeID     string       `yaml:"bridge_id" json:"bridge_id"`
	CaddyImage   string       `yaml:"caddy_image" json:"caddy_image"`
	RelayImage   string       `yaml:"relay_image" json:"relay_image"`
	RelayGateway netip.Addr   `yaml:"relay_gateway" json:"relay_gateway"`
	EdgeIP       netip.Addr   `yaml:"edge_ip" json:"edge_ip"`
}

func (p RemotePublicIngressPolicy) Normalized() (RemotePublicIngressPolicy, error) {
	if ids.Validate(ids.KindHost, p.HostID) != nil || !validRemoteIngressBridgeID(p.BridgeID) ||
		!imageref.IsDigestPinned(p.CaddyImage) || !strings.HasPrefix(p.CaddyImage, "docker.io/library/caddy@sha256:") ||
		!imageref.IsDigestPinned(p.RelayImage) || !p.RelayGateway.Is4() || !p.RelayGateway.IsPrivate() ||
		!p.EdgeIP.Is4() || !p.EdgeIP.IsPrivate() || p.EdgeIP == p.RelayGateway ||
		len(p.Addresses) == 0 || len(p.Addresses) > maximumRemoteIngressBindAddresses {
		return RemotePublicIngressPolicy{}, invalidRemoteIngressPolicy()
	}
	p.Addresses = slices.Clone(p.Addresses)
	slices.SortFunc(p.Addresses, netip.Addr.Compare)
	for i, address := range p.Addresses {
		if !address.IsGlobalUnicast() || address.Is4In6() || address.Zone() != "" ||
			address == p.RelayGateway || address == p.EdgeIP || (i > 0 && p.Addresses[i-1] == address) {
			return RemotePublicIngressPolicy{}, invalidRemoteIngressPolicy()
		}
	}
	return p, nil
}

func (p RemotePublicIngressPolicy) Digest() (string, error) {
	normalized, err := p.Normalized()
	if err != nil {
		return "", err
	}
	// The fixed typed fields and canonical address order are this version's format.
	wire, err := json.Marshal(normalized)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	hash := sha256.Sum256(append([]byte("groundplane.remote-public-ingress-policy.v1\x00"), wire...))
	return hex.EncodeToString(hash[:]), nil
}

func (p RemotePublicIngressPolicy) RelayAddress() netip.AddrPort {
	return netip.AddrPortFrom(p.RelayGateway, ingressexecution.RelayPort)
}

// AllowsBind requires a concrete nonempty subset for this exact Host.
func (p RemotePublicIngressPolicy) AllowsBind(hostID string, addresses []netip.Addr) bool {
	if p.HostID != hostID || len(addresses) == 0 || len(addresses) > len(p.Addresses) {
		return false
	}
	seen := make(map[netip.Addr]bool, len(addresses))
	for _, address := range addresses {
		if seen[address] || !slices.Contains(p.Addresses, address) {
			return false
		}
		seen[address] = true
	}
	return true
}

// RemotePublicIngressApproval projects the Agent's installed companion to the
// exact Controller approval shape. PrivateEdge transport is outside this mode.
func (c PublicIngressConfig) RemotePublicIngressApproval() (RemotePublicIngressPolicy, error) {
	if err := c.Validate(); err != nil {
		return RemotePublicIngressPolicy{}, err
	}
	if c.PrivateEdge != nil {
		return RemotePublicIngressPolicy{}, errs.New(errs.KindValidationFailed,
			"remote public ingress does not support the private edge companion")
	}
	p := RemotePublicIngressPolicy{
		HostID: c.HostID, Addresses: c.AllowedBindAddresses, BridgeID: c.Bridge,
		CaddyImage: c.Image, RelayImage: c.Relay.Image, RelayGateway: c.Relay.Gateway, EdgeIP: c.Relay.EdgeIP,
	}
	return p.Normalized()
}

type RemotePublicIngressApprovals struct {
	hosts map[string]RemotePublicIngressPolicy
}

type ControllerPublicIngress struct {
	Local  *PublicIngressConfig
	Remote RemotePublicIngressApprovals
}

func LoadControllerPublicIngress(ctx context.Context, base string) (ControllerPublicIngress, error) {
	local, err := LoadPublicIngress(ctx, base)
	if err != nil {
		return ControllerPublicIngress{}, err
	}
	remote, err := LoadRemotePublicIngressApprovals(ctx, base)
	if err != nil {
		return ControllerPublicIngress{}, err
	}
	if local != nil {
		if _, exists := remote.ForHost(local.HostID); exists {
			return ControllerPublicIngress{}, errs.New(
				errs.KindValidationFailed, "public ingress Host cannot have both local and remote authority",
			)
		}
	}
	return ControllerPublicIngress{Local: local, Remote: remote}, nil
}

func (a RemotePublicIngressApprovals) Hosts() []string {
	ids := make([]string, 0, len(a.hosts))
	for id := range a.hosts {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (a RemotePublicIngressApprovals) ForHost(hostID string) (RemotePublicIngressPolicy, bool) {
	p, ok := a.hosts[hostID]
	p.Addresses = slices.Clone(p.Addresses)
	return p, ok
}

func LoadRemotePublicIngressApprovals(ctx context.Context, base string) (RemotePublicIngressApprovals, error) {
	var document *struct {
		Hosts []RemotePublicIngressPolicy `yaml:"hosts"`
	}
	present, err := loadCompanion(ctx, base, remotePublicIngressCompanion, &document, openRemoteIngressApprovals)
	if err != nil || !present {
		return RemotePublicIngressApprovals{}, err
	}
	if document == nil || len(document.Hosts) == 0 {
		return RemotePublicIngressApprovals{}, invalidRemoteIngressPolicy()
	}
	approvals := RemotePublicIngressApprovals{hosts: make(map[string]RemotePublicIngressPolicy, len(document.Hosts))}
	for _, input := range document.Hosts {
		p, err := input.Normalized()
		if err != nil {
			return RemotePublicIngressApprovals{}, err
		}
		if _, found := approvals.hosts[p.HostID]; found {
			return RemotePublicIngressApprovals{}, errs.New(
				errs.KindValidationFailed,
				"remote ingress approval repeats a Host",
			)
		}
		approvals.hosts[p.HostID] = p
	}
	return approvals, nil
}

func openRemoteIngressApprovals(path string) (*os.File, error) {
	link, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !link.Mode().IsRegular() || link.Mode().Perm()&0o022 != 0 {
		return nil, errs.New(errs.KindStateConflict, "remote ingress approval must be a protected regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || !os.SameFile(link, info) || info.Mode().Perm()&0o022 != 0 {
		_ = file.Close()
		return nil, errs.New(errs.KindStateConflict, "remote ingress approval changed while opening")
	}
	return file, nil
}

func validRemoteIngressBridgeID(id string) bool {
	if len(id) != 64 || id != strings.ToLower(id) {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func invalidRemoteIngressPolicy() error {
	return errs.New(
		errs.KindValidationFailed,
		"remote ingress approval requires an exact Host and approved bind and relay policy",
	)
}
