package releaseoperation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// Select generated dotenv sources used by the frozen candidate. A Blueprint
// can publish desired runtime before its first Release reaches file writes.
// Preserve acknowledged sources, and bind missing tiers to the generations
// selected by the same desired projection that produced the candidate.
func (service *Service) requiredReleaseEntryFiles(ctx context.Context, work workqueue.View,
	projection environmentprojection.EnvironmentComposeProjection, artifact *agentpb.ComposeArtifact,
	explicit, previous []taskmaterialization.Record,
) ([]taskmaterialization.Record, error) {
	uses, err := executionplan.RuntimeConfigurationFiles(ctx, artifact)
	if err != nil {
		return nil, err
	}
	declared := make(map[string]bool)
	for _, use := range uses {
		if !use.Bind {
			declared[use.Destination] = true
		}
	}
	for _, file := range explicit {
		delete(declared, file.Destination)
	}
	if len(declared) == 0 {
		return nil, nil
	}
	identities, err := composerender.ComposeIdentitySnapshotFromProjection(projection)
	if err != nil {
		return nil, err
	}
	scopes := map[string]composeidentity.Resource{environmentfile.EnvFileName(projection.EnvironmentID): {}}
	for _, identity := range identities.Services {
		scopes[environmentfile.ServiceEnvFileName(projection.EnvironmentID, identity.Name)] = identity
	}
	var required []string
	for _, use := range uses {
		if _, owned := scopes[use.Destination]; owned && declared[use.Destination] {
			required = append(required, use.Destination)
		}
	}
	if len(required) == 0 {
		return nil, nil
	}
	project, err := composerender.LoadNormalizedEnvironmentProject(ctx, projection)
	if err != nil {
		return nil, err
	}
	entries, err := composerender.ProjectEnvironmentEntries(project, projection.EnvironmentID,
		artifact.AuthorizedVolumeDir, identities.Services, projection.Entries)
	if err != nil {
		return nil, err
	}
	acknowledged := make(map[string]taskmaterialization.Record, len(previous))
	for _, file := range previous {
		acknowledged[file.Destination] = file
	}
	generated := make(map[string]composerender.EnvironmentEntryMaterialization, len(entries.Materializations))
	for _, input := range entries.Materializations {
		if input.OutputKind == taskmaterialization.OutputGeneratedEnvironment {
			generated[input.Destination] = input
		}
	}
	files := make([]taskmaterialization.Record, 0, len(required))
	for _, destination := range required {
		scope := scopes[destination]
		file, found := acknowledged[destination]
		if found && file.Source.Kind != taskmaterialization.SourceRemoval {
			if file.EnvironmentID != projection.EnvironmentID || file.ServiceID != scope.ID ||
				file.ServiceName != scope.Name || file.OutputKind != taskmaterialization.OutputGeneratedEnvironment ||
				file.Source.Kind != taskmaterialization.SourceGeneratedEnvironment {
				return nil, errs.New(
					errs.KindStateConflict,
					"Captured Release Entry file has a different acknowledged owner",
				)
			}
		} else {
			input, found := generated[destination]
			if !found || input.ServiceID != scope.ID || input.ServiceName != scope.Name {
				return nil, errs.New(errs.KindStateConflict, "Required Release Entry file has no captured source")
			}
			file, err = service.prepareReleaseEntryFile(ctx, work, projection, input)
			if err != nil {
				return nil, err
			}
		}
		files = append(files, file)
	}
	return files, nil
}

func (service *Service) prepareReleaseEntryFile(ctx context.Context, work workqueue.View,
	projection environmentprojection.EnvironmentComposeProjection, input composerender.EnvironmentEntryMaterialization,
) (taskmaterialization.Record, error) {
	if service.entryFileValues == nil {
		return taskmaterialization.Record{}, errs.New(
			errs.KindInternal,
			"Release Entry file resolver is not configured",
		)
	}
	content, err := service.entryFileValues.ResolveTaskMaterializationSource(
		ctx,
		projection.EnvironmentID,
		input.Source,
	)
	defer clear(content)
	if err != nil {
		return taskmaterialization.Record{}, err
	}
	digest := sha256.Sum256(content)
	task, item := work.Task.Task, work.Item.Item
	return taskmaterialization.Record{
		StepID:            ids.DeriveAt(ids.KindStep, task.CreatedAt, item.ID, "release-entry-step/"+input.Destination),
		MaterializationID: ids.DeriveAt(ids.KindConfig, task.CreatedAt, item.ID, "release-entry/"+input.Destination),
		EnvironmentID:     projection.EnvironmentID, Destination: input.Destination, ServiceID: input.ServiceID,
		ServiceName: input.ServiceName, OutputKind: input.OutputKind, UID: input.UID, GID: input.GID,
		Mode: uint32(
			input.Mode,
		), Length: uint64(len(content)), SHA256: hex.EncodeToString(digest[:]), Source: input.Source,
	}, nil
}
