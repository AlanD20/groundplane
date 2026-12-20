package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// NewManagedPostgresRestoreReviewer selects one acknowledged installation,
// runtime and protected configuration at the recovery selection's revision.
func NewManagedPostgresRestoreReviewer(store directRestoreSnapshotReader, installations *backingrecords.Repository,
	releases *releasequeries.Reader, sources *runtimeconfiguration.Repository, resolve ResolveBackingRestoreImage,
	replacement ResolvePostgresRestoreCandidateImage, missingReview ...ManagedPostgresMissingPrimaryReview,
) (ManagedInstanceRestoreReviewer, error) {
	if store == nil || installations == nil || releases == nil || sources == nil || resolve == nil ||
		replacement == nil || len(missingReview) > 1 || len(missingReview) == 1 && missingReview[0].Observe == nil {
		return nil, errs.New(errs.KindInternal, "Managed PostgreSQL restore review is not configured")
	}
	return func(ctx context.Context, owner backingrecords.BackupOwner, draft backingchange.Plan,
		runtimeInputID string, settings *PostgresRuntimeChangeSettings,
	) (*ManagedPostgresRestoreReview, error) {
		if ctx == nil ||
			(!managedPostgresOwnerMatches(owner, draft) && !managedDatabaseReplacementOwnerMatches(owner, draft)) {
			return nil, invalidManagedPostgresRestoreProfile()
		}
		installed, found, err := installations.FindManagedPostgresInstallation(ctx, owner)
		if err != nil || !found {
			return nil, err
		}
		desired, found, err := blueprints.ReadCurrentProjection(ctx, store, owner.EnvironmentID, owner.ReadRevision)
		if err != nil {
			return nil, err
		}
		topology := installed.Installation.Topology
		head := keyvalue.Condition{
			Key:         blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID),
			ModRevision: desired.Revision,
		}
		if !found || desired.ReadRevision != owner.ReadRevision ||
			desired.Record.RenderGeneration != topology.RenderGeneration ||
			!slices.Contains(installed.Conditions, head) {
			return nil, invalidManagedPostgresReviewSource()
		}
		serving, found, err := releases.GetPostgresRuntimeAt(
			ctx,
			owner.EnvironmentID,
			owner.ServiceID,
			owner.ReadRevision,
		)
		if err != nil {
			return nil, err
		}
		if !found || serving.ReadRevision != owner.ReadRevision || serving.Revision <= 0 ||
			serving.Revision > owner.ReadRevision || (installed.Installation.PromotionTaskID != "" &&
			(desired.Record.RevisionID != installed.Installation.PromotionTaskID || desired.Revision != installed.Revision ||
				serving.Revision != installed.Revision)) {
			return nil, invalidManagedPostgresReviewSource()
		}
		snapshot, headRevision, err := sources.ReadAcknowledged(ctx, owner.EnvironmentID, owner.ReadRevision)
		if err != nil {
			return nil, err
		}
		if headRevision <= 0 || headRevision > owner.ReadRevision {
			return nil, invalidManagedPostgresReviewSource()
		}
		candidate, err := captureManagedPostgresCandidate(ctx, owner, draft, topology, desired.Record,
			serving.Record, snapshot, resolve)
		if err != nil {
			return nil, err
		}
		workload, valid := postgresRuntimeChangeWorkload(candidate.Applied)
		if !valid {
			return nil, invalidManagedPostgresReviewSource()
		}
		mounts, mountGuards, err := reviewManagedPostgresAdditionalVolumes(
			ctx, store, owner, desired.Record, candidate.Applied, workload,
			topology.Primary.DataVolumeID, draft.CandidateVolume, settings,
		)
		if err != nil {
			return nil, err
		}
		candidate.additionalVolumes = mounts
		candidate.RuntimeInputID = runtimeInputID
		if len(missingReview) == 1 && draft.Operation == backingchange.RestoreInstance {
			candidate.predecessor, err = missingReview[0].observeMissing(ctx, owner, draft, installed)
			if err != nil {
				return nil, err
			}
		}
		var imageGuards []keyvalue.Condition
		if settings != nil {
			proposed, err := postgresRuntimeChangeProposedService(desired.Record.DesiredServices[0].Desired, *settings)
			if err != nil {
				return nil, err
			}
			candidate.Spec, err = managedRestoreCreationSpec(proposed, topology.Primary.DataVolumeID)
			if err != nil {
				return nil, err
			}
			candidate.Spec.Command = slices.Clone(proposed.Command)
			if settings.Image != nil {
				candidate.Image, candidate.LocalImageID, imageGuards, err = replacement(
					ctx, topology.HostID, owner.ReadRevision, proposed.Image, candidate.Image.ServiceID,
				)
				if err != nil {
					return nil, err
				}
			}
		}
		review, err := planManagedPostgresRestore(owner, draft, candidate, installed)
		if err != nil {
			return nil, err
		}
		review.Conditions, err = keyvalue.MergeExactGuards(review.Conditions, slices.Concat([]keyvalue.Condition{
			head,
			{Key: backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID), ModRevision: serving.Revision},
			{Key: runtimeconfiguration.HeadKey(owner.EnvironmentID), ModRevision: headRevision},
		}, imageGuards, mountGuards))
		if err == nil {
			review.Config, err = reviewedManagedPostgresRestoreConfig(
				candidate.Applied,
				review.Preparation,
				topology.HostID,
				settings != nil,
			)
		}
		if err != nil {
			clear(review.Preparation.RuntimeInput)
			return nil, err
		}
		return &review, nil
	}, nil
}

func captureManagedPostgresCandidate(ctx context.Context, owner backingrecords.BackupOwner, draft backingchange.Plan,
	topology backingchange.ManagedPostgresTopology, desired environmentprojection.EnvironmentComposeProjection,
	serving backingpostgresruntime.Record, snapshot runtimeconfiguration.Snapshot, resolve ResolveBackingRestoreImage,
) (ManagedPostgresCandidateReview, error) {
	var zero ManagedPostgresCandidateReview
	digest := sha256.Sum256(serving.Artifact)
	if hex.EncodeToString(digest[:]) != topology.PrimaryArtifactSHA256 ||
		serving.LocalImageID != topology.Primary.ImageID ||
		desired.EnvironmentID != owner.EnvironmentID ||
		len(desired.DesiredServices) != 1 ||
		len(desired.DesiredZones) != 1 {
		return zero, invalidManagedPostgresReviewSource()
	}
	logical, zone := desired.DesiredServices[0], desired.DesiredZones[0]
	if logical.EnvironmentID != owner.EnvironmentID || logical.Desired.ID != owner.ServiceID ||
		logical.BackingNetworkID != owner.BackingNetworkID || zone.EnvironmentID != owner.EnvironmentID ||
		zone.Desired.ID != owner.BackingNetworkID {
		return zero, invalidManagedPostgresReviewSource()
	}
	spec, err := managedRestoreCreationSpec(logical.Desired, topology.Primary.DataVolumeID)
	if err != nil {
		return zero, err
	}
	spec.Command = slices.Clone(logical.Desired.Command)
	artifact, workload, err := backingpostgresruntime.Select(serving)
	if err != nil {
		return zero, err
	}
	if artifact.GetArtifactId() != topology.PrimaryArtifactID ||
		workload.GetServiceId() != topology.Primary.ServiceID ||
		workload.GetComposeName() != topology.Primary.ComposeName {
		return zero, invalidManagedPostgresReviewSource()
	}
	physical := logical.Desired
	physical.ID = topology.Primary.ServiceID
	image, err := capturePostgresRestoreImage(ctx, physical, workload, serving.LocalImageID, resolve)
	if err != nil {
		return zero, err
	}
	identity, err := ManagedPostgresCandidateIdentity(draft.ID)
	if err != nil {
		return zero, err
	}
	image.ServiceID = identity.ID
	file, err := captureManagedPostgresRestoreFile(desired, snapshot, draft.ID, identity.ID)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresCandidateReview{
		ConsumerZone: zone.Desired, Spec: spec, Image: image, LocalImageID: serving.LocalImageID,
		PostgresTools: serving.ToolsImage, GeneratedEnv: file, Applied: artifact,
	}, nil
}

func reviewedManagedPostgresRestoreConfig(
	applied *agentpb.ComposeArtifact,
	prepared executionplan.ManagedPostgresPreparation,
	hostID string,
	required bool,
) (*PostgresRuntimeChangeConfigDiff, error) {
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		prepared.Plan, prepared.Authority, prepared.AuthorityInput, hostID, prepared.RuntimeInput,
	)
	if err != nil {
		return nil, err
	}
	return postgresInstanceRestoreConfigDiff(applied, runtime, required)
}

func managedRestoreCreationSpec(desired core.Service, volumeID string) (adapters.CreationSpec, error) {
	spec, err := adapters.BackingCreationSpec(desired.Adapter, desired.AdapterVersion, desired.Authentication)
	if err != nil {
		return adapters.CreationSpec{}, err
	}
	if desired.Adapter != "postgres" || desired.AdapterVersion != "16" || desired.Name != spec.ServiceName ||
		!slices.Equal(desired.Healthcheck.Test, spec.HealthCommand) || !slices.Equal(desired.Expose, spec.Expose) ||
		desired.Healthcheck.Disable || desired.Healthcheck.Validate() != nil || desired.Healthcheck.StartInterval != "" ||
		desired.Hooks != nil || len(desired.Environment) != 0 || len(desired.Entrypoint) != 0 ||
		len(desired.DependsOn) != 0 || len(desired.Aliases) != 0 || desired.Logging != (core.ServiceLogging{}) ||
		desired.WorkingDir != "" || desired.User != "" || desired.Restart != "unless-stopped" || desired.Replicas != 1 ||
		!slices.Contains(desired.Mounts, core.Mount{Volume: volumeID, Mount: spec.MountPath}) {
		return adapters.CreationSpec{}, invalidManagedPostgresReviewSource()
	}
	spec.Image = desired.Image
	spec.Healthcheck, spec.ShmSizeMiB, spec.PostgresConfig = desired.Healthcheck, desired.ShmSizeMiB, desired.PostgresConfig
	err = configureCreation(&spec, apiTypes.BackingServiceCreate{
		Resources: &apiTypes.ServiceResources{Mem: desired.Resources.Mem, CPUs: desired.Resources.CPUs},
	}, false)
	return spec, err
}

func captureManagedPostgresRestoreFile(
	desired environmentprojection.EnvironmentComposeProjection,
	snapshot runtimeconfiguration.Snapshot,
	reviewID, candidateID string,
) (*agentpb.MaterializeFile, error) {
	file, err := acknowledgedRestoreEnvironmentFile(desired, snapshot)
	if err != nil {
		return nil, err
	}
	if file.ServiceID == candidateID || !executionplan.IsManagedPostgresGeneratedEnvironmentSource(file) {
		return nil, invalidManagedPostgresReviewSource()
	}
	at, err := ids.Timestamp(ids.KindPlan, reviewID)
	if err != nil {
		return nil, err
	}
	file.ServiceID, file.ServiceName = candidateID, "gp-db-instance-"+strings.ToLower(candidateID)
	file.Destination = environmentfile.ServiceEnvFileName(desired.EnvironmentID, file.ServiceName)
	return taskmaterialization.BuildFileDescriptor(
		file,
		ids.DeriveAt(ids.KindConfig, at, reviewID, "instance-restore-compose"),
	)
}

func invalidManagedPostgresReviewSource() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL restore requires the exact acknowledged primary and its supported configuration",
	)
}
