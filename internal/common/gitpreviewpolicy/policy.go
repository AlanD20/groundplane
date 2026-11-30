// Package gitpreviewpolicy defines the reviewed opt-in for same-repository
// pull-request previews in one tenant-owned project.
package gitpreviewpolicy

import (
	"regexp"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/gitpreviewbuild"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	MaximumProjectLimit   = 256
	EnvironmentPrefixBits = 28
)

var branchPattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_./-]{0,254}$`)
var presetPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

// Source identifies the exact installed GitHub App grant. BaseRef belongs to
// the policy because the provider read must recheck retargeted pull requests.
type Source struct {
	ConnectionID   string   `json:"connection_id"`
	ScopeKind      ids.Kind `json:"scope_kind"`
	ScopeID        string   `json:"scope_id"`
	Generation     uint64   `json:"generation"`
	InstallationID int64    `json:"installation_id"`
	RepositoryID   int64    `json:"repository_id"`
}

func (source Source) Validate() error {
	if source.ScopeKind != ids.KindProject && source.ScopeKind != ids.KindTenant ||
		ids.Validate(
			source.ScopeKind,
			source.ScopeID,
		) != nil || ids.Validate(ids.Kind("ghc"), source.ConnectionID) != nil ||
		source.Generation == 0 || source.InstallationID <= 0 || source.RepositoryID <= 0 {
		return errs.New(errs.KindValidationFailed, "Preview policy source is invalid")
	}
	return nil
}

// Policy authorizes new preview effects only while its record and its source
// grant remain current. Owned preview cleanup does not require this record.
type Policy struct {
	TenantID           string                 `json:"tenant_id"`
	ProjectID          string                 `json:"project_id"`
	Source             Source                 `json:"source"`
	BaseRef            string                 `json:"base_ref"`
	PresetID           string                 `json:"preset_id"`
	HostnameSuffix     string                 `json:"hostname_suffix"`
	Quota              int                    `json:"quota"`
	CIDRPool           string                 `json:"cidr_pool"`
	Delivery           gitpreviewbuild.Config `json:"delivery"`
	RuntimeSecretNames string                 `json:"runtime_secret_names,omitempty"`
}

func (policy Policy) Validate() error {
	if err := policy.Source.Validate(); err != nil {
		return err
	}
	if err := ValidateRuntimeSecretNames(policy.RuntimeSecretNames); err != nil {
		return err
	}
	if err := policy.Delivery.Validate(); err != nil {
		return err
	}
	if ids.Validate(ids.KindTenant, policy.TenantID) != nil || ids.Validate(ids.KindProject, policy.ProjectID) != nil ||
		(policy.Source.ScopeKind == ids.KindTenant && policy.Source.ScopeID != policy.TenantID) ||
		(policy.Source.ScopeKind == ids.KindProject && policy.Source.ScopeID != policy.ProjectID) {
		return errs.New(
			errs.KindValidationFailed,
			"Preview policy requires a GitHub App connection in its destination scope",
		)
	}
	pool, err := ipam.ParseIPv4Prefix(policy.CIDRPool)
	validPool := err == nil && pool.String() == policy.CIDRPool && pool.Bits() <= EnvironmentPrefixBits &&
		policy.Quota <= 1<<(EnvironmentPrefixBits-pool.Bits())
	if !validPool || !validBranch(policy.BaseRef) || !presetPattern.MatchString(policy.PresetID) ||
		!strings.Contains(policy.HostnameSuffix, ".") || !dnsname.ValidWithin(policy.HostnameSuffix, 189) ||
		policy.Quota < 1 || policy.Quota > MaximumProjectLimit {
		return errs.New(
			errs.KindValidationFailed,
			"Preview policy base, reviewed preset, hostname, quota or CIDR pool is invalid",
		)
	}
	return nil
}

func validBranch(ref string) bool {
	if !branchPattern.MatchString(ref) || strings.Contains(ref, "..") || strings.HasSuffix(ref, ".") ||
		strings.HasPrefix(ref, "refs/") {
		return false
	}
	for component := range strings.SplitSeq(ref, "/") {
		if component == "" || strings.HasPrefix(component, ".") || strings.HasSuffix(component, ".lock") {
			return false
		}
	}
	return true
}
