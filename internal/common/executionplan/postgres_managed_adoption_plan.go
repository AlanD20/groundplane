package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedPostgresAdoptionPlan describes a successor to the exact Direct
// incumbent. Its preflight records which PGDATA inode may be reused after a
// separate exclusive retirement proof. This plan grants no custody or effects.
type ManagedPostgresAdoptionPlan struct {
	Review              workexecution.Input              `json:"review"`
	Consumers           workexecution.Input              `json:"consumers"`
	ReadRevision        int64                            `json:"read_revision"`
	ConditionsSHA256    string                           `json:"conditions_sha256"`
	Prior               workexecution.Input              `json:"prior"`
	PriorBytes          []byte                           `json:"prior_bytes"`
	Preflight           ManagedPostgresAdoptionPreflight `json:"preflight"`
	UpstreamNetworkID   string                           `json:"upstream_network_id"`
	UpstreamSubnet      netip.Prefix                     `json:"upstream_subnet"`
	PrimaryUpstreamIP   netip.Addr                       `json:"primary_upstream_ip"`
	ProxyUpstreamIP     netip.Addr                       `json:"proxy_upstream_ip"`
	SpareIP             netip.Addr                       `json:"spare_ip"`
	ProxyImageReference string                           `json:"proxy_image_reference"`
	ProxyImageID        string                           `json:"proxy_image_id"`
}

type ManagedPostgresAdoptionRuntime struct {
	RenderGeneration  uint64
	PrimaryServiceID  string
	PrimaryName       string
	PrimaryArtifactID string
	ProxyServiceID    string
	ProxyName         string
	ProxyArtifactID   string
	Route             backingendpoint.ManagedRoute
}

// Runtime derives physical identities and the first exact Envoy configuration.
// The proxy takes the consumer address and alias recorded in Preflight only
// after the prior owner is exclusively retired.
func (plan ManagedPostgresAdoptionPlan) Runtime(volumeRoot string) (ManagedPostgresAdoptionRuntime, []byte, error) {
	var zero ManagedPostgresAdoptionRuntime
	target, err := OpenPostgresRecoveryCatalogTarget(plan.PriorBytes, plan.Prior, volumeRoot)
	prior := target.Predecessor
	at, idErr := ids.Timestamp(ids.KindPlan, plan.Review.ID)
	if err != nil || idErr != nil || plan.Review.Validate() != nil || plan.Consumers.Validate() != nil ||
		plan.ReadRevision < prior.ServingRevision || !workloadimage.LocalIDValid("sha256:"+plan.ConditionsSHA256) ||
		plan.Preflight.Validate(target, plan.Preflight.ConsumerSubnet) != nil ||
		prior.Target.RenderGeneration >= (1<<53)-1 || ids.Validate(ids.KindNetwork, plan.UpstreamNetworkID) != nil ||
		plan.UpstreamNetworkID == prior.ConsumerNetworkID || !ValidManagedPostgresAdoptionSubnet(plan.UpstreamSubnet) ||
		plan.UpstreamSubnet.Bits() != 29 || plan.UpstreamSubnet.Overlaps(plan.Preflight.ConsumerSubnet) ||
		!imageref.IsDigestPinned(plan.ProxyImageReference) ||
		!workloadimage.LocalIDValid(plan.ProxyImageID) || plan.ProxyImageID == prior.Target.ImageID {
		return zero, nil, invalidManagedPostgresAdoptionPlan()
	}
	if plan.PrimaryUpstreamIP == plan.ProxyUpstreamIP || plan.PrimaryUpstreamIP == plan.SpareIP ||
		plan.ProxyUpstreamIP == plan.SpareIP ||
		ipam.ValidateUsableIPv4(plan.UpstreamSubnet, plan.PrimaryUpstreamIP) != nil ||
		ipam.ValidateUsableIPv4(plan.UpstreamSubnet, plan.ProxyUpstreamIP) != nil ||
		ipam.ValidateUsableIPv4(plan.UpstreamSubnet, plan.SpareIP) != nil {
		return zero, nil, invalidManagedPostgresAdoptionPlan()
	}
	primary, releaseID, err := backingchange.ManagedPostgresCandidateIDs(plan.Review.ID)
	if err != nil {
		return zero, nil, err
	}
	proxy := ids.DeriveAt(ids.KindService, at, plan.Review.ID, "managed-postgres-adoption-proxy")
	if primary == prior.Target.ServiceID || proxy == prior.Target.ServiceID || primary == proxy {
		return zero, nil, invalidManagedPostgresAdoptionPlan()
	}
	runtime := ManagedPostgresAdoptionRuntime{
		RenderGeneration: prior.Target.RenderGeneration + 1,
		PrimaryServiceID: primary, PrimaryName: "gp-db-instance-" + strings.ToLower(primary),
		PrimaryArtifactID: ids.DeriveAt(ids.KindConfig, at, plan.Review.ID, "managed-postgres-adoption-primary"),
		ProxyServiceID:    proxy, ProxyName: "gp-db-proxy-" + strings.ToLower(proxy),
		ProxyArtifactID: ids.DeriveAt(ids.KindConfig, at, plan.Review.ID, "managed-postgres-adoption-proxy"),
		Route: backingendpoint.ManagedRoute{
			ReleaseID:  releaseID,
			Generation: 1,
			Upstream:   plan.PrimaryUpstreamIP,
		},
	}
	if runtime.PrimaryArtifactID == prior.AppliedArtifactID || runtime.ProxyArtifactID == prior.AppliedArtifactID {
		return zero, nil, invalidManagedPostgresAdoptionPlan()
	}
	manifest, err := backingendpoint.RenderManagedProxy(
		releaseID,
		1,
		backingchange.ManagedPostgresPort,
		plan.PrimaryUpstreamIP,
	)
	return runtime, manifest, err
}

func CaptureManagedPostgresAdoptionPlan(
	plan ManagedPostgresAdoptionPlan,
	volumeRoot string,
) ([]byte, workexecution.Input, error) {
	_, manifest, err := plan.Runtime(volumeRoot)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.New()
	digest.Write([]byte("groundplane/managed-postgres-adoption-plan/v1\x00"))
	digest.Write(raw)
	digest.Write(manifest)
	return raw, workexecution.Input{ID: plan.Review.ID, SHA256: hex.EncodeToString(digest.Sum(nil))}, nil
}

func OpenManagedPostgresAdoptionPlan(
	raw []byte,
	approved workexecution.Input,
	volumeRoot string,
) (ManagedPostgresAdoptionPlan, error) {
	var plan ManagedPostgresAdoptionPlan
	if len(raw) == 0 || len(raw) > 16*1024 || approved.Validate() != nil || json.Unmarshal(raw, &plan) != nil {
		return ManagedPostgresAdoptionPlan{}, invalidManagedPostgresAdoptionPlan()
	}
	canonical, captured, err := CaptureManagedPostgresAdoptionPlan(plan, volumeRoot)
	if err != nil || captured != approved || !bytes.Equal(canonical, raw) {
		return ManagedPostgresAdoptionPlan{}, invalidManagedPostgresAdoptionPlan()
	}
	return plan, nil
}

func invalidManagedPostgresAdoptionPlan() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL adoption plan differs from the reviewed incumbent or reserved topology",
	)
}
