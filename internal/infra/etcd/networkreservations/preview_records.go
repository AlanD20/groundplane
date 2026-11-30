package networkreservations

import (
	"encoding/hex"
	"net/netip"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	previewPoolRegistryKey  = "/v1/indexes/git-previews/by-network-pool/global/-"
	previewPoolRegistryKind = "preview_pool_registry"
	previewChildBits        = 28
	maximumPreviewPoolQuota = 256
)

type PreviewPoolReservation struct {
	TenantID  string `json:"tenant_id"`
	ProjectID string `json:"project_id"`
	CIDR      string `json:"cidr"`
	Quota     int    `json:"quota"`
	Withdrawn bool   `json:"withdrawn,omitempty"`
}

type PreviewLeaseIdentity struct {
	TenantID      string `json:"tenant_id"`
	ProjectID     string `json:"project_id"`
	PreviewID     string `json:"preview_id"`
	Generation    uint64 `json:"generation"`
	EnvironmentID string `json:"environment_id"`
	CreateTaskID  string `json:"create_task_id"`
}

type PreviewEnvironmentLease struct {
	PreviewLeaseIdentity
	NetworkPool string `json:"network_pool"`
}

type previewPoolRegistry struct {
	Pools  map[string]PreviewPoolReservation  `json:"pools"`
	Leases map[string]PreviewEnvironmentLease `json:"leases"`
}

func (pool PreviewPoolReservation) prefix() (netip.Prefix, error) {
	prefix, err := ipam.ParseIPv4Prefix(pool.CIDR)
	if err != nil || prefix.String() != pool.CIDR || prefix.Bits() > previewChildBits ||
		pool.Quota < 1 || pool.Quota > maximumPreviewPoolQuota ||
		uint64(pool.Quota) > uint64(1)<<(previewChildBits-prefix.Bits()) ||
		ids.Validate(ids.KindTenant, pool.TenantID) != nil || ids.Validate(ids.KindProject, pool.ProjectID) != nil {
		return netip.Prefix{}, errs.New(
			errs.KindValidationFailed,
			"preview policy requires a canonical IPv4 pool with enough /28 CIDRs for its project quota",
		)
	}
	return prefix, nil
}

func ValidPreviewPoolCIDR(value string) bool {
	prefix, err := ipam.ParseIPv4Prefix(value)
	return err == nil && prefix.String() == value && prefix.Bits() <= previewChildBits
}

func ValidPreviewOwner(previewID string, generation uint64) bool {
	_, err := hex.DecodeString(previewID)
	return len(previewID) == 64 && strings.ToLower(previewID) == previewID && err == nil && generation != 0
}

func (identity PreviewLeaseIdentity) valid() bool {
	return ValidPreviewOwner(identity.PreviewID, identity.Generation) &&
		ids.Validate(
			ids.KindTenant,
			identity.TenantID,
		) == nil && ids.Validate(ids.KindProject, identity.ProjectID) == nil &&
		ids.Validate(ids.KindEnvironment, identity.EnvironmentID) == nil &&
		ids.Validate(ids.KindTask, identity.CreateTaskID) == nil
}

type previewGeneration struct {
	projectID  string
	previewID  string
	generation uint64
}

func (identity PreviewLeaseIdentity) previewGeneration() previewGeneration {
	return previewGeneration{identity.ProjectID, identity.PreviewID, identity.Generation}
}

func (registry previewPoolRegistry) validate() error {
	poolPrefixes := make(map[string]netip.Prefix, len(registry.Pools))
	prefixes := make([]netip.Prefix, 0, len(registry.Pools))
	ipv4 := netip.MustParsePrefix("0.0.0.0/0")
	for projectID, pool := range registry.Pools {
		prefix, err := pool.prefix()
		if err != nil || projectID != pool.ProjectID || ipam.ValidateChild(ipv4, prefix, prefixes) != nil {
			return corruptPreviewPools()
		}
		poolPrefixes[projectID] = prefix
		prefixes = append(prefixes, prefix)
	}
	used := make(map[string][]netip.Prefix, len(registry.Pools))
	generations := make(map[previewGeneration]bool, len(registry.Leases))
	for environmentID, lease := range registry.Leases {
		policy := registry.Pools[lease.ProjectID]
		owner := lease.previewGeneration()
		prefix, err := ipam.ParseIPv4Prefix(lease.NetworkPool)
		if !lease.valid() || environmentID != lease.EnvironmentID || lease.TenantID != policy.TenantID ||
			generations[owner] || len(used[lease.ProjectID]) >= policy.Quota ||
			err != nil || prefix.String() != lease.NetworkPool || prefix.Bits() != previewChildBits ||
			ipam.ValidateChild(poolPrefixes[lease.ProjectID], prefix, used[lease.ProjectID]) != nil {
			return corruptPreviewPools()
		}
		generations[owner] = true
		used[lease.ProjectID] = append(used[lease.ProjectID], prefix)
	}
	return nil
}

func corruptPreviewPools() error {
	return errs.New(errs.KindInternal, "preview CIDR reservations are inconsistent")
}
