package publicingress

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// TunnelHostnameAuthority is the operator-declared public hostname ownership
// of one enabled Tunnel. A nil Hostnames declaration is deliberately distinct
// from an explicit empty declaration: nil means that provider ownership is not
// yet known, while an empty slice declares that the Tunnel owns no hostnames.
type TunnelHostnameAuthority struct {
	Enabled   bool
	Hostnames *[]string
}

// TunnelAuthorityFromDesired reads only the closed edge-tunnel capability.
// Disabled and absent Components own no desired provider hostnames.
func TunnelAuthorityFromDesired(input core.BlueprintDesiredInput) (TunnelHostnameAuthority, error) {
	spec, found := input.Components[string(core.ComponentCapabilityEdgeTunnel)]
	if !found || !spec.Enabled {
		return TunnelHostnameAuthority{}, nil
	}
	if spec.Implementation != core.ComponentKindEdgeCloudflare {
		return TunnelHostnameAuthority{}, errs.New(
			errs.KindValidationFailed,
			"enabled edge-tunnel hostname authority has an invalid implementation",
		)
	}
	return TunnelHostnameAuthority{
		Enabled: true, Hostnames: core.CanonicalTunnelPublicHostnames(spec.Settings.PublicHostnames),
	}, nil
}

func (authority TunnelHostnameAuthority) Equal(other TunnelHostnameAuthority) bool {
	return authority.Enabled == other.Enabled &&
		(!authority.Enabled || core.EqualTunnelPublicHostnames(authority.Hostnames, other.Hostnames))
}

type tunnelAuthorityReader interface {
	claimReader
	Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error)
}

// PrepareTunnelHostnameAuthority contributes the Tunnel side of public
// hostname exclusion to the same transaction that advances the Environment's
// desired head. Direct Host publication owns the exact claim records. Tunnel
// publication checks those records and advances their shared generation, so
// neither writer can win from a stale view of the other.
func PrepareTunnelHostnameAuthority(
	ctx context.Context,
	store tunnelAuthorityReader,
	environmentID string,
	before, after TunnelHostnameAuthority,
	revision int64,
) (workqueue.Change, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return workqueue.Change{}, err
	}
	if store == nil || ids.Validate(ids.KindEnvironment, environmentID) != nil || revision <= 0 {
		return workqueue.Change{}, errs.New(
			errs.KindValidationFailed,
			"Tunnel hostname authority requires an Environment and captured revision",
		)
	}
	if err := validateTunnelAuthority(before); err != nil {
		return workqueue.Change{}, err
	}
	if err := validateTunnelAuthority(after); err != nil {
		return workqueue.Change{}, err
	}
	changed := !before.Equal(after)
	if !after.Enabled && !changed {
		return workqueue.Change{}, nil
	}

	var generation keyvalue.Condition
	var err error
	switch {
	case after.Enabled && after.Hostnames == nil:
		generation, err = requireNoHostnameClaims(ctx, store, revision)
	case after.Enabled:
		var owners map[string]string
		owners, generation, err = ReadHostnameOwners(ctx, store, *after.Hostnames, revision)
		if err == nil && len(owners) != 0 {
			err = errs.New(
				errs.KindResourceInUse,
				"withdraw Host public ingress before assigning its hostname to a Tunnel",
			)
		}
	default:
		generation, err = readClaimGeneration(ctx, store, revision)
	}
	if err != nil {
		return workqueue.Change{}, err
	}
	change := workqueue.Change{Conditions: []keyvalue.Condition{generation}}
	if !changed {
		return change, nil
	}
	mutation, err := claimGenerationMutation()
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Mutations = []keyvalue.Mutation{mutation}
	return change, nil
}

func validateTunnelAuthority(authority TunnelHostnameAuthority) error {
	if !authority.Enabled {
		if authority.Hostnames != nil {
			return errs.New(errs.KindValidationFailed, "disabled Tunnel cannot own public hostnames")
		}
		return nil
	}
	if authority.Hostnames == nil {
		return nil
	}
	if !dnsname.ValidExactPublicHostnames(*authority.Hostnames) {
		return errs.New(errs.KindValidationFailed, "Tunnel public hostnames are invalid")
	}
	return nil
}

func requireNoHostnameClaims(
	ctx context.Context,
	store tunnelAuthorityReader,
	revision int64,
) (keyvalue.Condition, error) {
	generation, err := readClaimGeneration(ctx, store, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	result, err := store.Range(ctx, keyvalue.RangeRequest{
		Prefix: claimPrefix, Limit: 1, Revision: revision,
	})
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if result == nil || result.ReadRevision != revision || len(result.Values) > 1 {
		return keyvalue.Condition{}, recordcodec.CorruptRecord()
	}
	if len(result.Values) != 0 {
		entry := result.Values[0]
		actual, decodeErr := recordcodec.Decode[owner](entry.Value, claimKind)
		if decodeErr != nil || len(entry.Key) <= len(claimPrefix) || entry.Key[:len(claimPrefix)] != claimPrefix ||
			entry.ModRevision <= 0 || entry.ModRevision > revision || ids.Validate(ids.KindHost, actual.HostID) != nil ||
			ids.Validate(ids.KindEnvironment, actual.EnvironmentID) != nil {
			return keyvalue.Condition{}, recordcodec.CorruptRecord()
		}
		return keyvalue.Condition{}, errs.New(
			errs.KindResourceInUse,
			"declare the Tunnel's exact public hostnames before combining it with Host public ingress",
		)
	}
	return generation, nil
}

func claimGenerationMutation() (keyvalue.Mutation, error) {
	value, err := recordcodec.Encode(claimGenerationKind, claimGeneration{})
	if err != nil {
		return keyvalue.Mutation{}, err
	}
	return keyvalue.Mutation{Type: keyvalue.MutationPut, Key: claimGenerationKey, Value: value}, nil
}
