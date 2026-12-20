package backingservices

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/core"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type managedPostgresInstallationReader interface {
	ReadManagedPostgresInstallation(
		context.Context,
		backingrecords.BackupOwner,
	) (backingrecords.ManagedPostgresInstallationSnapshot, error)
}

// ManagedPostgresCandidateReview holds configuration selected by the
// Backing Service owner at the reviewed revision. Container and network
// placement come only from the installed topology and derived review IDs.
type ManagedPostgresCandidateReview struct {
	ConsumerZone      core.Zone
	Spec              adapters.CreationSpec
	Image             composerender.BackingRuntimeImage
	LocalImageID      string
	PostgresTools     string
	GeneratedEnv      *agentpb.MaterializeFile
	Applied           *agentpb.ComposeArtifact
	RuntimeInputID    string
	predecessor       *managedPostgresMissingPrimary
	additionalVolumes []reviewedPostgresVolumeMount
}

type ManagedPostgresRestoreReview struct {
	Preparation  executionplan.ManagedPostgresPreparation
	Installation workexecution.Input
	Conditions   []keyvalue.Condition
	Config       *PostgresRuntimeChangeConfigDiff
	PriorAbsence []byte
}

// PlanManagedPostgresRestore uses a durable installed listener and its
// reserved spare private address. The caller must capture the intended image
// and generated configuration on the same owner snapshot.
func PlanManagedPostgresRestore(
	ctx context.Context,
	reader managedPostgresInstallationReader,
	owner backingrecords.BackupOwner,
	draft backingchange.Plan,
	candidate ManagedPostgresCandidateReview,
) (ManagedPostgresRestoreReview, error) {
	var zero ManagedPostgresRestoreReview
	if ctx == nil || reader == nil || !managedPostgresOwnerMatches(owner, draft) {
		return zero, invalidManagedPostgresRestoreProfile()
	}
	installed, err := reader.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return zero, err
	}
	return planManagedPostgresRestore(owner, draft, candidate, installed)
}

func planManagedPostgresRestore(owner backingrecords.BackupOwner, draft backingchange.Plan,
	candidate ManagedPostgresCandidateReview, installed backingrecords.ManagedPostgresInstallationSnapshot,
) (ManagedPostgresRestoreReview, error) {
	var zero ManagedPostgresRestoreReview
	source := installed.Installation.Topology
	if installed.ReadRevision != owner.ReadRevision || installed.Reference.Validate() != nil ||
		draft.PriorRuntime != nil && *draft.PriorRuntime != installed.Reference || draft.PriorAbsence != nil ||
		draft.PriorVolume != "" && draft.PriorVolume != source.Primary.DataVolumeID ||
		draft.EndpointEpoch != 0 && draft.EndpointEpoch != source.Route.Generation ||
		candidate.ConsumerZone.ID != owner.BackingNetworkID || managedCandidateVolumeOccupied(owner, draft.CandidateVolume) {
		return zero, invalidManagedPostgresRestoreProfile()
	}
	draft.PriorRuntime = &installed.Reference
	guards := installed.Conditions
	var absence []byte
	if predecessor := candidate.predecessor; predecessor != nil {
		var err error
		guards, err = keyvalue.MergeExactGuards(guards, predecessor.guards)
		if err != nil {
			return zero, err
		}
		if predecessor.reference != (workexecution.Input{}) {
			if draft.Operation != backingchange.RestoreInstance || len(predecessor.encoded) == 0 {
				return zero, invalidManagedPostgresRestoreProfile()
			}
			draft.PriorRuntime, draft.PriorAbsence = nil, &predecessor.reference
			absence = predecessor.encoded
		}
	}
	draft.PriorVolume, draft.EndpointEpoch = source.Primary.DataVolumeID, source.Route.Generation
	profile, err := managedPostgresReplacementProfile(owner, draft, candidate, source)
	if err != nil {
		return zero, err
	}
	at, _ := ids.Timestamp(ids.KindPlan, draft.ID)
	inputID := candidate.RuntimeInputID
	if inputID == "" {
		inputID = ids.DeriveAt(ids.KindPlan, at, draft.ID, "instance-restore-runtime")
	}
	var preparation executionplan.ManagedPostgresPreparation
	if managedDatabaseReplacementOwnerMatches(owner, draft) {
		preparation, err = prepareManagedPostgresReplacement(inputID, draft, profile)
	} else {
		preparation, err = PrepareManagedPostgresInstanceRestore(inputID, draft, profile)
	}
	if err != nil {
		return zero, err
	}
	return ManagedPostgresRestoreReview{
		Preparation:  preparation,
		Installation: installed.Reference,
		Conditions:   guards,
		PriorAbsence: absence,
	}, nil
}

func managedPostgresReplacementProfile(owner backingrecords.BackupOwner, draft backingchange.Plan,
	candidate ManagedPostgresCandidateReview, source backingchange.ManagedPostgresTopology,
) (ManagedPostgresRestoreProfile, error) {
	identity, err := ManagedPostgresCandidateIdentity(draft.ID)
	if err != nil {
		return ManagedPostgresRestoreProfile{}, err
	}
	identity.VolumeID, identity.UpstreamIP = draft.CandidateVolume, source.SpareIP
	topology := ManagedBackingTopologyInput{
		ServiceID: owner.ServiceID, Environment: owner.Environment, Adapter: owner.Adapter, Version: owner.AdapterVersion,
		CandidateSpec: candidate.Spec, Candidate: identity, CandidateImageID: candidate.LocalImageID, PostgresToolsImage: candidate.PostgresTools,
		Prior: &ManagedBackingRuntimeIdentity{ID: source.Primary.ServiceID, ReleaseID: source.Route.ReleaseID,
			VolumeID: source.Primary.DataVolumeID, UpstreamIP: source.Route.Upstream},
		PriorVolume: core.Volume{
			ID:  source.Primary.DataVolumeID,
			Key: source.Primary.DataVolumeKey,
		}, ConsumerZone: candidate.ConsumerZone,
		UpstreamNetworkID: source.UpstreamNetwork.ID, UpstreamSubnet: source.UpstreamSubnet, ProxyID: source.Proxy.ServiceID,
		ProxyImageID: source.Proxy.ImageID, ProxyUpstreamIP: source.ProxyUpstreamIP, ProxyGeneration: source.Route.Generation,
		ProxyTargetRuntimeID: source.Primary.ServiceID,
	}
	at, _ := ids.Timestamp(ids.KindPlan, draft.ID)
	return ManagedPostgresRestoreProfile{
		Topology: topology, HostID: source.HostID, Proxy: source.Proxy, ConsumerDockerID: source.ConsumerNetwork.DockerID,
		ConsumerEndpointID: source.ConsumerEndpointID, ConsumerIP: source.ConsumerIP, UpstreamDockerID: source.UpstreamNetwork.DockerID,
		CandidateArtifactID: ids.DeriveAt(ids.KindConfig, at, draft.ID, "instance-restore-compose"),
		CandidateGeneration: source.RenderGeneration + 1, CandidateImage: candidate.Image,
		CandidateEnvironment: candidate.GeneratedEnv,
		additionalVolumes:    candidate.additionalVolumes,
	}, nil
}

// ManagedPostgresCandidateIdentity allows the existing image and generated
// file capture to bind to the same replacement instance before rendering.
func ManagedPostgresCandidateIdentity(reviewID string) (ManagedBackingRuntimeIdentity, error) {
	service, release, err := backingchange.ManagedPostgresCandidateIDs(reviewID)
	return ManagedBackingRuntimeIdentity{ID: service, ReleaseID: release}, err
}

// RequireManagedPostgresRestoreAdmission reopens both the reviewed candidate
// and the installed topology at the current owner revision. These guards
// belong in the same transaction as any future native restore publication.
// The prerequisite grants no Agent operation and does not change traffic.
func RequireManagedPostgresRestoreAdmission(
	ctx context.Context,
	reader managedPostgresInstallationReader,
	owner backingrecords.BackupOwner,
	review ManagedPostgresRestoreReview,
	hostID string,
) ([]keyvalue.Condition, error) {
	prepared := review.Preparation
	if ctx == nil || reader == nil || !managedPostgresOwnerMatches(owner, prepared.Plan) ||
		review.Installation.Validate() != nil {
		return nil, invalidManagedPostgresRestoreProfile()
	}
	installed, err := reader.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return nil, err
	}
	source := installed.Installation.Topology
	authority := prepared.Authority
	identity, err := ManagedPostgresCandidateIdentity(prepared.Plan.ID)
	if err != nil || installed.ReadRevision != owner.ReadRevision || installed.Reference != review.Installation ||
		prepared.Plan.PriorRuntime == nil || *prepared.Plan.PriorRuntime != review.Installation ||
		source.HostID != hostID || authority.Proxy != source.Proxy || authority.ConsumerNetwork != source.ConsumerNetwork ||
		authority.ConsumerEndpointID != source.ConsumerEndpointID || authority.ConsumerIP != source.ConsumerIP ||
		authority.UpstreamNetwork != source.UpstreamNetwork || authority.Transition.Before != source.Route ||
		authority.Transition.Port != source.Port || authority.Transition.After.Upstream != source.SpareIP ||
		authority.Transition.After.ReleaseID != identity.ReleaseID || authority.CandidateServiceID != identity.ID ||
		authority.CandidateRenderGeneration != source.RenderGeneration+1 ||
		prepared.Plan.PriorVolume != source.Primary.DataVolumeID || authority.OriginalVolumeKey != source.Primary.DataVolumeKey ||
		managedCandidateVolumeOccupied(owner, prepared.Plan.CandidateVolume) {
		return nil, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL restore installation or reserved candidate changed after review",
		)
	}
	if _, err := executionplan.OpenManagedPostgresPreparation(prepared.Plan, authority, prepared.AuthorityInput, hostID, prepared.RuntimeInput); err != nil {
		return nil, err
	}
	return installed.Conditions, nil
}

func managedPostgresOwnerMatches(owner backingrecords.BackupOwner, plan backingchange.Plan) bool {
	return owner.Adapter == "postgres" && owner.AdapterVersion == "16" && owner.ReadRevision > 0 &&
		plan.Mode == backingchange.Managed && plan.Operation == backingchange.RestoreInstance && !plan.Maintenance &&
		owner.ProjectID == plan.BackingProject && owner.EnvironmentID == plan.Environment && owner.ServiceID == plan.Service
}

func managedCandidateVolumeOccupied(owner backingrecords.BackupOwner, candidate string) bool {
	key := managedBackingVolumeKey(candidate)
	for _, volume := range owner.Volumes {
		if volume.ID == candidate || strings.EqualFold(volume.Key, key) {
			return true
		}
	}
	return false
}
