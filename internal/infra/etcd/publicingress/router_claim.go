package publicingress

import (
	"context"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	environmentRouterClaimKind = "public-ingress-environment-router-claim"
	maxEnvironmentClaimHosts   = 512
)

// EnvironmentRouterClaim is a bounded reverse index over authoritative Host
// publications. Every listed Host has this exact Environment router in its
// applied or pending publication.
type EnvironmentRouterClaim struct {
	EnvironmentID     string   `json:"environment_id"`
	RouterComponentID string   `json:"router_component_id"`
	HostIDs           []string `json:"host_ids"`
}

func EnvironmentRouterClaimKey(environmentID string) string {
	return "/v1/public-ingress/environments/" + environmentID + "/router-claim"
}

func (claim EnvironmentRouterClaim) valid() bool {
	return ids.Validate(ids.KindEnvironment, claim.EnvironmentID) == nil &&
		ids.Validate(ids.KindComponent, claim.RouterComponentID) == nil &&
		len(claim.HostIDs) > 0 && len(claim.HostIDs) <= maxEnvironmentClaimHosts &&
		ordered(claim.HostIDs, strings.Compare, func(hostID string) bool {
			return ids.Validate(ids.KindHost, hostID) == nil
		})
}

// ReadEnvironmentRouterClaim returns the exact reverse claim and a condition
// that lets an Environment mutation fence creation, change, or release in its
// own transaction. A missing key returns an empty marker and zero-revision
// condition.
func ReadEnvironmentRouterClaim(
	ctx context.Context,
	reader claimReader,
	environmentID string,
	revision int64,
) (EnvironmentRouterClaim, keyvalue.Condition, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return EnvironmentRouterClaim{}, keyvalue.Condition{}, err
	}
	if ids.Validate(ids.KindEnvironment, environmentID) != nil || revision <= 0 {
		return EnvironmentRouterClaim{}, keyvalue.Condition{}, errs.New(
			errs.KindValidationFailed,
			"public ingress router claim requires an Environment and captured revision",
		)
	}
	key := EnvironmentRouterClaimKey(environmentID)
	read, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return EnvironmentRouterClaim{}, keyvalue.Condition{}, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return EnvironmentRouterClaim{}, keyvalue.Condition{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	condition := keyvalue.Condition{Key: key}
	if read.Values[0] == nil {
		return EnvironmentRouterClaim{EnvironmentID: environmentID}, condition, nil
	}
	entry := read.Values[0]
	claim, err := recordcodec.Decode[EnvironmentRouterClaim](entry.Value, environmentRouterClaimKind)
	if err != nil || entry.Key != key || entry.ModRevision <= 0 || entry.ModRevision > revision ||
		claim.EnvironmentID != environmentID || !claim.valid() {
		return EnvironmentRouterClaim{}, keyvalue.Condition{}, recordcodec.CorruptRecord()
	}
	condition.ModRevision = entry.ModRevision
	claim.HostIDs = slices.Clone(claim.HostIDs)
	return claim, condition, nil
}

// RequireEnvironmentRouterUnclaimed rejects mutations that can change the
// exact router or Routes serving a Host publication. Callers must append the
// returned condition to the same accepted-action or pre-effect transaction.
func RequireEnvironmentRouterUnclaimed(
	ctx context.Context,
	reader claimReader,
	environmentID string,
	revision int64,
) (keyvalue.Condition, error) {
	claim, condition, err := ReadEnvironmentRouterClaim(ctx, reader, environmentID, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if claim.RouterComponentID != "" {
		return keyvalue.Condition{}, errs.New(
			errs.KindResourceInUse,
			"withdraw the Host public ingress publication before changing its Environment router or Routes",
		)
	}
	return condition, nil
}
