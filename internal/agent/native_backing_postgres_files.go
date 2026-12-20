package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/entrymaterializer"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func verifyDirectPostgresGeneratedFile(
	ctx context.Context,
	bound executionplan.BoundBackingChange,
	volumeRoot string,
) error {
	volumeDir, err := environmentpath.Derive(volumeRoot, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: bound.Plan.BackingProject, EnvironmentID: bound.Plan.Environment,
	})
	if err != nil {
		return err
	}
	artifact := bound.Runtime.GetCompose()
	files := bound.Runtime.GetFiles()
	if volumeDir != artifact.GetAuthorizedVolumeDir() || len(files) != 1 {
		return invalidDirectPostgresGeneratedFile()
	}
	expectedPath, err := entrymaterialization.GeneratedEnvDestination(bound.Plan.Environment, "")
	if err != nil {
		return err
	}
	descriptor := files[0]
	if descriptor.GetArtifactId() != artifact.GetArtifactId() ||
		descriptor.GetEnvironmentId() != bound.Plan.Environment ||
		descriptor.GetDestination() != expectedPath ||
		descriptor.GetServiceId() != "" ||
		descriptor.GetServiceName() != "" ||
		descriptor.GetOutputKind() != agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV ||
		descriptor.GetUid() != 0 ||
		descriptor.GetGid() != 0 ||
		descriptor.GetMode() != uint32(entrymaterialization.ModePrivate) ||
		descriptor.GetLength() > entrymaterialization.MaximumContentBytes ||
		len(descriptor.GetSha256()) != len(entrymaterialization.Digest{}) {
		return invalidDirectPostgresGeneratedFile()
	}
	digest := entrymaterialization.Digest(descriptor.GetSha256())
	if err := entrymaterializer.VerifyExistingGeneratedEnvironment(ctx, volumeRoot, volumeDir, descriptor.GetLength(), digest); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errs.WrapJoined(errs.KindStateConflict, invalidDirectPostgresGeneratedFile(), err)
	}
	return nil
}

func invalidDirectPostgresGeneratedFile() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL replacement configuration differs from the approved generated Environment file",
	)
}
