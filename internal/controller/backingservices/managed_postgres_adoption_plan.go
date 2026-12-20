package backingservices

import (
	"bytes"
	"cmp"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
)

// ManagedPostgresAdoptionPlacement is the fixed-revision selection for the
// existing Environment and current Agent. The eventual native publisher must
// reserve this exact unused private Zone in the same Work claim transaction.
type ManagedPostgresAdoptionPlacement struct {
	Actor            workexecution.Identity
	ReadRevision     int64
	UpstreamID       string
	UpstreamSubnet   netip.Prefix
	PrimaryIP        netip.Addr
	ProxyIP          netip.Addr
	SpareIP          netip.Addr
	PostgresManifest imagefetch.Plan
	EnvoyPlatform    release.ProxyImage
	Envoy            release.WorkloadSeal
	Conditions       []keyvalue.Condition
}

type ManagedPostgresAdoptionPreparation struct {
	Plan       executionplan.ManagedPostgresAdoptionPlan
	Reference  workexecution.Input
	Encoded    []byte
	Conditions []keyvalue.Condition
}

// CompileManagedPostgresAdoption freezes the unchanged consumer endpoint,
// exact old applied configuration, retained inode and next private topology.
// It does not allocate addresses or permit a second writable PGDATA mount.
func CompileManagedPostgresAdoption(source ManagedPostgresAdoptionSource, placement ManagedPostgresAdoptionPlacement,
	volumeRoot string,
) (ManagedPostgresAdoptionPreparation, error) {
	var zero ManagedPostgresAdoptionPreparation
	target, subnet, err := openManagedPostgresAdoptionTarget(source, volumeRoot)
	if err != nil {
		return zero, err
	}
	prior := target.Predecessor
	reference, err := managedPostgresAdoptionObservationReference(
		source.readReference,
		source.Owner.ReadRevision,
		source.Preflight,
		source.Conditions,
	)
	consumers, consumerErr := changeledger.InstanceConsumerReference(source.ConsumerReference.ID, source.Consumers)
	if err != nil || consumerErr != nil || source.readReference.Validate() != nil || reference != source.Reference ||
		source.Preflight.Validate(target, subnet) != nil || consumers != source.ConsumerReference ||
		source.StableAlias != source.Preflight.StableAlias || source.Owner.RenderGeneration != prior.Target.RenderGeneration ||
		source.Owner.ReadRevision <= 0 || placement.ReadRevision != source.Owner.ReadRevision ||
		placement.Actor != source.Preflight.Actor || !validManagedAdoptionImages(source, placement) {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	// Re-capture the concrete artifact, including its legacy data mount key.
	// A similarly named or newly compiled Compose workload is insufficient.
	priorBytes, priorReference, err := executionplan.CaptureBackingInstancePredecessor(
		source.PriorRuntime.ID,
		volumeRoot,
		executionplan.BackingInstancePredecessorCapture{Target: prior.Target, HostID: prior.HostID,
			ServingRevision: prior.ServingRevision, ConsumerNetworkID: prior.ConsumerNetworkID, Applied: source.Applied},
	)
	if err != nil || priorReference != source.PriorRuntime || !bytes.Equal(priorBytes, source.PriorRuntimeBytes) {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	guards, err := managedAdoptionPlacementGuards(source, placement)
	if err != nil {
		return zero, err
	}
	digest, err := backingrecords.ManagedPostgresAdoptionConditionsSHA256(guards, placement.ReadRevision)
	if err != nil {
		return zero, err
	}
	plan := executionplan.ManagedPostgresAdoptionPlan{
		Review: source.Reference, Consumers: source.ConsumerReference, ReadRevision: placement.ReadRevision,
		ConditionsSHA256: digest, Prior: priorReference, PriorBytes: priorBytes, Preflight: source.Preflight,
		UpstreamNetworkID: placement.UpstreamID, UpstreamSubnet: placement.UpstreamSubnet,
		PrimaryUpstreamIP: placement.PrimaryIP, ProxyUpstreamIP: placement.ProxyIP, SpareIP: placement.SpareIP,
		ProxyImageReference: placement.Envoy.RequestedReference, ProxyImageID: placement.Envoy.LocalImageID,
	}
	encoded, sealed, err := executionplan.CaptureManagedPostgresAdoptionPlan(plan, volumeRoot)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresAdoptionPreparation{Plan: plan, Reference: sealed, Encoded: encoded, Conditions: guards}, nil
}

func validManagedAdoptionImages(source ManagedPostgresAdoptionSource, placement ManagedPostgresAdoptionPlacement) bool {
	postgres, envoy := placement.PostgresManifest, placement.EnvoyPlatform
	return postgres.Validate() == nil &&
		(source.Preflight.ImageID == postgres.ConfigDigest || source.Preflight.ImageID == postgres.ManifestDigest) &&
		envoy.Validate() == nil &&
		envoy.Platform.Architecture == postgres.Architecture &&
		(envoy.Platform.Variant == postgres.Variant ||
			postgres.Architecture == "arm64" && (envoy.Platform.Variant == "" || postgres.Variant == "")) &&
		release.ValidateWorkloadSeal(placement.Envoy) == nil &&
		placement.Envoy.ReplicaCount == 1 &&
		placement.Envoy.RequestedReference == envoy.Reference() &&
		envoy.MatchesLocalImageID(placement.Envoy.LocalImageID)
}

func managedAdoptionPlacementGuards(
	source ManagedPostgresAdoptionSource,
	placement ManagedPostgresAdoptionPlacement,
) ([]keyvalue.Condition, error) {
	pool, err := ipam.ParseIPv4Prefix(source.Owner.Environment.NetworkPool)
	if err != nil || ipam.ValidateChild(pool, source.Preflight.ConsumerSubnet, nil) != nil ||
		ipam.ValidateChild(pool, placement.UpstreamSubnet, []netip.Prefix{source.Preflight.ConsumerSubnet}) != nil {
		return nil, invalidManagedPostgresAdoptionSource()
	}
	zoneGuard := networkreservations.ZonePoolRegistryKey(source.Owner.EnvironmentID)
	var images, zones bool
	for _, condition := range placement.Conditions {
		images = images || condition.Key == imagefence.Key
		zones = zones || condition.Key == zoneGuard && condition.ModRevision > 0
	}
	guards, err := changeledger.JoinPostgresCredentialReadConditions(source.Conditions, placement.Conditions)
	if err != nil || !images || !zones {
		return nil, invalidManagedPostgresAdoptionSource()
	}
	for _, condition := range guards {
		if condition.ModRevision > placement.ReadRevision {
			return nil, invalidManagedPostgresAdoptionSource()
		}
	}
	slices.SortFunc(guards, func(left, right keyvalue.Condition) int {
		return cmp.Compare(left.Key, right.Key)
	})
	return guards, nil
}
