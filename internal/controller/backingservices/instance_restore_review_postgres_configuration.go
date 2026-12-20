package backingservices

import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	materialization "github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	entryrecord "github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	dockerreference "github.com/distribution/reference"
)

type ResolveBackingRestoreImage func(ctx context.Context, pinnedReference, architecture string) (imagefetch.Plan, error)

// NewDirectPostgresRestoreConfigurationCapture selects only acknowledged
// configuration and the exact installed image. Legacy provisioning sealed only
// the leaf image and local ID, so the resolver may read that immutable leaf.
func NewDirectPostgresRestoreConfigurationCapture(
	releases *releasequeries.Reader,
	sources *runtimeconfiguration.Repository,
	resolve ResolveBackingRestoreImage,
	replacement ResolvePostgresRestoreCandidateImage,
) (DirectPostgresRestoreConfigurationCapture, error) {
	if releases == nil || sources == nil || resolve == nil || replacement == nil {
		return nil, errs.New(errs.KindInternal, "Direct PostgreSQL restore configuration dependencies are incomplete")
	}
	return func(ctx context.Context, request DirectPostgresRestoreConfigurationRequest) (DirectPostgresRestoreConfiguration, error) {
		var zero DirectPostgresRestoreConfiguration
		owner, desired := request.Request.Owner, request.Desired
		if ctx == nil || owner.ReadRevision <= 0 || owner.Adapter != "postgres" || owner.AdapterVersion != "16" ||
			desired.EnvironmentID != owner.EnvironmentID || desired.RenderGeneration == 0 ||
			request.RenderGeneration <= desired.RenderGeneration || request.RenderGeneration-desired.RenderGeneration != 1 ||
			len(desired.DesiredServices) != 1 || desired.DesiredServices[0].Desired.ID != owner.ServiceID {
			return zero, invalidDirectPostgresRestore()
		}
		serving, found, err := releases.GetPostgresRuntimeAt(
			ctx,
			owner.EnvironmentID,
			owner.ServiceID,
			owner.ReadRevision,
		)
		if err != nil {
			return zero, err
		}
		if !found || serving.ReadRevision != owner.ReadRevision || serving.Revision <= 0 ||
			serving.Revision > owner.ReadRevision || serving.Record.LocalImageID != request.LocalImageID {
			return zero, invalidDirectPostgresRestore()
		}
		artifact, workload, err := backingpostgresruntime.Select(serving.Record)
		if err != nil {
			return zero, err
		}
		// The runtime reviewer has verified the canonical network name and alias
		// for this same record. Restore artifacts attach to an external network.
		if len(artifact.GetServices()) != 1 {
			return zero, invalidDirectPostgresRestore()
		}
		image, err := capturePostgresRestoreImage(
			ctx,
			desired.DesiredServices[0].Desired,
			workload,
			request.LocalImageID,
			resolve,
		)
		if err != nil {
			return zero, err
		}
		snapshot, configurationRevision, err := sources.ReadAcknowledged(ctx, owner.EnvironmentID, owner.ReadRevision)
		if err != nil {
			return zero, err
		}
		if configurationRevision <= 0 || configurationRevision > owner.ReadRevision {
			return zero, invalidDirectPostgresRestore()
		}
		file, err := captureDirectRestoreFile(desired, snapshot, request.Request.CandidateArtifactID)
		if err != nil {
			return zero, err
		}
		configuration := DirectPostgresRestoreConfiguration{
			ReadRevision: owner.ReadRevision, Mode: backingchange.Direct, Image: image, Files: []*agentpb.MaterializeFile{file},
			Conditions: []keyvalue.Condition{
				{Key: backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID), ModRevision: serving.Revision},
				{Key: runtimeconfiguration.HeadKey(owner.EnvironmentID), ModRevision: configurationRevision},
			},
		}
		if request.Request.Settings != nil && request.Request.Settings.Image != nil {
			proposed, err := postgresRuntimeChangeProposedService(
				desired.DesiredServices[0].Desired,
				*request.Request.Settings,
			)
			if err != nil {
				return zero, err
			}
			image, local, guards, err := replacement(
				ctx,
				request.HostID,
				owner.ReadRevision,
				proposed.Image,
				owner.ServiceID,
			)
			if err != nil {
				return zero, err
			}
			configuration.ReplacementImage, configuration.ReplacementLocalImageID = image, local
			configuration.Conditions, err = keyvalue.MergeExactGuards(configuration.Conditions, guards)
			if err != nil {
				return zero, err
			}
		}
		return configuration, nil
	}, nil
}

func capturePostgresRestoreImage(ctx context.Context, desired core.Service, applied *agentpb.ComposeService,
	localImageID string, resolve ResolveBackingRestoreImage,
) (composerender.BackingRuntimeImage, error) {
	return captureBackingRestoreImage(ctx, desired, applied, localImageID, "postgres", "16", resolve)
}

func captureBackingRestoreImage(ctx context.Context, desired core.Service, applied *agentpb.ComposeService,
	localImageID, adapter, version string, resolve ResolveBackingRestoreImage,
) (composerender.BackingRuntimeImage, error) {
	var zero composerender.BackingRuntimeImage
	named, err := dockerreference.ParseNormalizedNamed(desired.Image)
	tag, tagged := named.(dockerreference.NamedTagged)
	pinned, digested := named.(dockerreference.Digested)
	if err != nil || !tagged || !digested || !backingcatalog.ValidImage(adapter, version, desired.Image) ||
		applied.GetServiceId() != desired.ID || applied.GetImageArchitecture() == "" || applied.GetImageOs() != "linux" {
		return zero, invalidDirectBackingRestoreConfiguration()
	}
	repository, _ := strings.CutSuffix(desired.Image, ":"+tag.Tag()+"@"+pinned.Digest().String())
	child := pinned.Digest().String()
	image := composerender.BackingRuntimeImage{ServiceID: desired.ID, Repository: repository, SelectedTag: tag.Tag(),
		ChildDigest: pinned.Digest().
			Encoded(),
		Architecture: applied.GetImageArchitecture(), Variant: applied.GetImageVariant()}
	if applied.GetImageRepository() != "" {
		image.IndexDigest = hex.EncodeToString(applied.GetImageIndexDigest())
		image.ConfigDigest = hex.EncodeToString(applied.GetImageConfigDigest())
		if !matchesBackingRestoreImage(image, applied, desired) || applied.GetImageReference() != image.Reference() ||
			len(applied.GetImageIndexDigest()) != 32 || len(applied.GetImageConfigDigest()) != 32 ||
			(localImageID != "sha256:"+image.ConfigDigest && localImageID != child) {
			return zero, invalidDirectBackingRestoreConfiguration()
		}
		return image, nil
	}
	// No mutable tag lookup is used. A selection made from a single manifest
	// carries that digest as both root and leaf. Its config is verified against
	// the local image in the acknowledged placement.
	if applied.GetImageReference() != localImageID || applied.GetImageSelectedTag() != "" ||
		len(
			applied.GetImageIndexDigest(),
		) != 0 || len(applied.GetImageChildDigest()) != 0 || len(applied.GetImageConfigDigest()) != 0 {
		return zero, invalidDirectBackingRestoreConfiguration()
	}
	canonical := dockerreference.TrimNamed(named).String()
	reference := canonical + "@" + child
	resolved, err := resolve(ctx, reference, image.Architecture)
	if err != nil {
		return zero, err
	}
	if resolved.Validate() != nil || resolved.Requested != reference || resolved.Repository != canonical ||
		resolved.ManifestDigest != child || resolved.Architecture != image.Architecture || resolved.Variant != image.Variant ||
		(localImageID != resolved.ConfigDigest && localImageID != child) {
		return zero, invalidDirectBackingRestoreConfiguration()
	}
	image.IndexDigest, image.ConfigDigest = image.ChildDigest, strings.TrimPrefix(resolved.ConfigDigest, "sha256:")
	return image, nil
}

func captureDirectRestoreFile(
	desired environmentprojection.EnvironmentComposeProjection,
	snapshot runtimeconfiguration.Snapshot,
	artifactID string,
) (*agentpb.MaterializeFile, error) {
	file, err := acknowledgedRestoreEnvironmentFile(desired, snapshot)
	if err != nil {
		return nil, err
	}
	if file.Destination != environmentfile.EnvFileName(desired.EnvironmentID) || file.ServiceID != "" ||
		file.ServiceName != "" {
		return nil, invalidDirectBackingRestoreConfiguration()
	}
	return materialization.BuildFileDescriptor(file, artifactID)
}

func acknowledgedRestoreEnvironmentFile(
	desired environmentprojection.EnvironmentComposeProjection,
	snapshot runtimeconfiguration.Snapshot,
) (
	materialization.Record, error,
) {
	var zero materialization.Record
	if snapshot.EnvironmentID != desired.EnvironmentID || snapshot.Generation == 0 ||
		snapshot.Generation > desired.RenderGeneration || len(snapshot.Files) != 1 {
		return zero, invalidBackingRestoreConfiguration()
	}
	file := snapshot.Files[0]
	generated := file.Source.GeneratedEnvironment
	if materialization.ValidateRecord(file, snapshot.Generation) != nil ||
		file.EnvironmentID != desired.EnvironmentID ||
		file.OutputKind != materialization.OutputGeneratedEnvironment ||
		generated == nil {
		return zero, invalidBackingRestoreConfiguration()
	}
	refs := make(map[string]materialization.GeneratedEnvironmentEntryReference, len(generated.Values))
	for _, value := range generated.Values {
		refs[value.Name] = value
	}
	valueRecords := entryrecord.IndexValueRecords(desired.Entries)
	for _, entry := range desired.Entries {
		if entry.EnvironmentID != desired.EnvironmentID || entry.Entry.Kind != core.EntryKindEnv {
			return zero, invalidBackingRestoreConfiguration()
		}
		if entry.Entry.ExposesReferences() {
			continue
		}
		valueRecord, err := valueRecords.Resolve(entry)
		if err != nil {
			return zero, invalidBackingRestoreConfiguration()
		}
		storage := materialization.EntryValueStoragePlain
		if valueRecord.Entry.Encrypted() {
			storage = materialization.EntryValueStorageSecret
		}
		value := refs[entry.Entry.Key]
		if !entry.Entry.ExposesAll() || value.DestinationEntryID() != entry.Entry.ID ||
			value.Value != (materialization.EntryValueReference{EntryID: valueRecord.Entry.ID,
				ValueGenerationID: valueRecord.CurrentValueGenerationID, Storage: storage}) {
			return zero, invalidBackingRestoreConfiguration()
		}
		delete(refs, entry.Entry.Key)
	}
	if len(refs) != 0 {
		return zero, invalidBackingRestoreConfiguration()
	}
	return file, nil
}

func invalidDirectBackingRestoreConfiguration() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct restore requires the exact acknowledged Backing Service configuration",
	)
}

func invalidBackingRestoreConfiguration() error {
	return errs.New(
		errs.KindStateConflict,
		"Restore requires the acknowledged Backing Service environment and exact entry generations",
	)
}
