package repositorybuild

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"syscall"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/buildsource"
	"github.com/AlanD20/groundplane/internal/infra/etcd/executiondiagnostics"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/repositorybuilder"
	"github.com/AlanD20/groundplane/internal/infra/repositoryimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Source interface {
	WriteManagedBuildSource(context.Context, gitdelivery.ManagedBuildInput, string, io.Writer) error
}

type NativeExecutor struct {
	root        string
	store       workqueueReader
	source      Source
	builder     *repositorybuilder.Builder
	diagnostics *executiondiagnostics.Repository
}

func NewNativeExecutor(
	root string,
	store workqueueReader,
	source Source,
	builder *repositorybuilder.Builder,
	diagnostics *executiondiagnostics.Repository,
) (*NativeExecutor, error) {
	if store == nil || source == nil || builder == nil || diagnostics == nil ||
		!filepath.IsAbs(root) || filepath.Clean(root) != root {
		return nil, errs.New(errs.KindValidationFailed, "repository Build staging configuration is incomplete")
	}
	return &NativeExecutor{root: root, store: store, source: source, builder: builder, diagnostics: diagnostics}, nil
}

type workqueueReader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

func (executor *NativeExecutor) Check(ctx context.Context, _ gitdelivery.Binding) error {
	if err := executor.checkRoot(); err != nil {
		return err
	}
	return executor.builder.ValidateHost(ctx)
}

func (executor *NativeExecutor) Build(
	ctx context.Context,
	input gitdelivery.ManagedBuildInput,
	attempt workexecution.Attempt,
) (string, error) {
	if err := executor.checkRoot(); err != nil {
		return "", err
	}
	staging, err := executor.stagingPath(attempt)
	if err != nil {
		return "", err
	}
	platform, err := executor.Platform(ctx, input.Placement)
	if err != nil {
		return "", err
	}
	if err := os.Mkdir(staging, 0o700); err != nil {
		return "", errs.New(errs.KindStateConflict, "private repository Build staging directory could not be opened")
	}
	build := buildPlan(staging, platform, input, attempt)
	observer := buildObserver{repository: executor.diagnostics, attempt: attempt}
	if err := observer.run(ctx, retrieveBuildSource, func(ctx context.Context) error {
		return executor.stageSource(ctx, input, attempt.TaskID, staging, build.Workspace)
	}); err != nil {
		return "", err
	}
	var archive *os.File
	var archiveSize int64
	err = observer.run(ctx, executeImageBuild, func(ctx context.Context) error {
		file, err := os.OpenFile(filepath.Join(staging, "image.oci.tar"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if err != nil {
			return errs.New(errs.KindInternal, "private repository Build output could not be created")
		}
		archive = file
		artifact, err := executor.builder.Execute(ctx, build, archive)
		if err != nil {
			return err
		}
		info, err := archive.Stat()
		if err != nil || info.Size() != artifact.Bytes || artifact.Bytes <= 0 {
			return errs.New(errs.KindStateConflict, "managed image build archive size could not be verified")
		}
		archiveSize = artifact.Bytes
		return nil
	})
	if archive != nil {
		defer archive.Close()
	}
	if err != nil {
		return "", err
	}
	var digest string
	if err := observer.run(ctx, publishBuildImage, func(ctx context.Context) error {
		result, err := (repositoryimage.Local{}).Publish(ctx, repositoryimage.PublishInput{
			Repository: input.ImageRepository, Platform: platform, Archive: archive, Size: archiveSize,
		})
		digest = result.Digest
		return err
	}); err != nil {
		return "", err
	}
	if err := os.RemoveAll(staging); err != nil {
		return "", errs.New(errs.KindStateConflict, "repository Build staging cleanup requires recovery")
	}
	return digest, nil
}

func (executor *NativeExecutor) Reconcile(
	ctx context.Context,
	input gitdelivery.ManagedBuildInput,
	attempt workexecution.Attempt,
) error {
	if err := executor.checkRoot(); err != nil {
		return err
	}
	staging, err := executor.stagingPath(attempt)
	if err != nil {
		return err
	}
	build := buildPlan(staging, "linux/"+runtime.GOARCH, input, attempt)
	if err := executor.builder.Reconcile(ctx, build); err != nil {
		return err
	}
	if err := os.RemoveAll(staging); err != nil {
		return errs.New(errs.KindStateConflict, "repository Build staging cleanup requires recovery")
	}
	return nil
}

func (executor *NativeExecutor) stageSource(
	ctx context.Context,
	input gitdelivery.ManagedBuildInput,
	taskID, staging, workspace string,
) error {
	if err := os.Mkdir(workspace, 0o700); err != nil {
		return errs.New(errs.KindInternal, "private repository Build source directory could not be created")
	}
	name := filepath.Join(staging, "source.tar.gz")
	archive, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return errs.New(errs.KindInternal, "private repository Build source archive could not be created")
	}
	defer archive.Close()
	if err := executor.source.WriteManagedBuildSource(ctx, input, taskID, archive); err != nil {
		return err
	}
	if _, err := archive.Seek(0, io.SeekStart); err != nil {
		return errs.New(errs.KindInternal, "private repository Build source archive could not be read")
	}
	if err := buildsource.ExtractArchive(ctx, archive, workspace); err != nil {
		return err
	}
	if err := os.Remove(name); err != nil {
		return errs.New(errs.KindStateConflict, "private repository Build source archive could not be retired")
	}
	return nil
}

func (executor *NativeExecutor) Platform(ctx context.Context, placement gitdelivery.Placement) (string, error) {
	platform := "linux/" + runtime.GOARCH
	if !placement.Remote {
		return platform, nil
	}
	destination, err := hostbindings.ReadPlatform(ctx, executor.store, placement.HostID, 0)
	if err != nil {
		return "", err
	}
	if destination.Revision == 0 || destination.Record.OS+"/"+destination.Record.Architecture != platform {
		return "", errs.New(errs.KindStateConflict, "the destination requires a matching native build platform")
	}
	return platform, nil
}

func (executor *NativeExecutor) checkRoot() error {
	info, err := os.Lstat(executor.root)
	actual, pathErr := filepath.EvalSymlinks(executor.root)
	if err != nil || pathErr != nil || actual != executor.root || !info.IsDir() || info.Mode().Perm() != 0o700 {
		return errs.New(errs.KindRequestForbidden, "private repository Build staging is unavailable")
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !ok || owner.Uid != 0 {
		return errs.New(errs.KindRequestForbidden, "private repository Build staging must be root owned")
	}
	return nil
}

func (executor *NativeExecutor) stagingPath(attempt workexecution.Attempt) (string, error) {
	if ids.Validate(ids.KindAttempt, attempt.ID) != nil || ids.Validate(ids.KindTask, attempt.TaskID) != nil {
		return "", errs.New(errs.KindValidationFailed, "invalid repository Build staging identity")
	}
	return filepath.Join(executor.root, attempt.TaskID+"-"+attempt.ID), nil
}

func buildPlan(
	staging, platform string,
	input gitdelivery.ManagedBuildInput,
	attempt workexecution.Attempt,
) repositorybuilder.Input {
	return repositorybuilder.Input{
		TaskID: attempt.TaskID, AttemptID: attempt.ID, Workspace: filepath.Join(staging, "source"),
		Dockerfile: input.Binding.Dockerfile, Context: input.Binding.BuildContext, Stage: input.Binding.BuildTarget,
		Platform: platform, Arguments: input.Binding.BuildArgs,
	}
}
