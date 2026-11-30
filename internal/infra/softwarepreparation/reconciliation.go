package softwarepreparation

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"syscall"

	"github.com/AlanD20/groundplane/internal/infra/agentimagemetadata"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Reconciliation struct {
	Cleaned  bool
	Verified bool
}

// Reconcile retires only this captured operation's builder, client and scratch.
// It may fetch and verify immutable published outputs, but never downloads source,
// builds or pushes again. The caller must exclude the previous executing process first.
func (preparer *Preparer) Reconcile(ctx context.Context, input Input, checkpoint Result) (Reconciliation, error) {
	if err := ValidateInput(input); err != nil {
		return Reconciliation{}, err
	}
	if err := ValidateResult(checkpoint, input.Source, true); err != nil {
		return Reconciliation{}, err
	}
	if err := preparer.validateWorkspaceRoots(); err != nil {
		return Reconciliation{}, err
	}
	workspace, found, err := preparer.operationWorkspace(input.OperationID)
	if err != nil {
		return Reconciliation{}, err
	}
	if found {
		info, err := os.Lstat(workspace)
		if err != nil {
			return Reconciliation{}, errs.Wrap(errs.KindInternal, err)
		}
		status, ok := info.Sys().(*syscall.Stat_t)
		if !info.IsDir() || info.Mode().Perm() != 0o700 || !ok || status.Uid != uint32(os.Geteuid()) {
			return Reconciliation{}, errs.New(
				errs.KindStateConflict,
				"software preparation cleanup workspace ownership is unsafe",
			)
		}
	} else {
		workspace = filepath.Join(preparer.workspaceRoot, ".software-preparation-"+input.OperationID)
	}
	if err := agentimagemetadata.Cleanup(ctx, input.OperationID); err != nil {
		return Reconciliation{}, err
	}
	operation := staleDockerOperation(preparer, workspace, input.OperationID, input.Source)
	if found {
		if err := operation.cleanup(ctx); err != nil {
			return Reconciliation{}, err
		}
		if err := os.RemoveAll(workspace); err != nil {
			return Reconciliation{}, errs.Wrap(errs.KindInternal, err)
		}
	} else if err := operation.verifyAbsentBuildResources(ctx); err != nil {
		return Reconciliation{}, err
	}
	result := Reconciliation{Cleaned: true}
	if ValidateResult(checkpoint, input.Source, false) != nil {
		return result, nil
	}
	if err := preparer.verifyArtifacts(ctx, checkpoint, input.OperationID); err != nil {
		return result, err
	}
	result.Verified = true
	return result, nil
}

// A missing pathname can mean that its filesystem is unavailable. Before
// accepting cleanup, prove that Docker does not retain any exact names owned by
// this operation. Do not start a client mounted against a missing workspace.
func (operation *dockerOperation) verifyAbsentBuildResources(ctx context.Context) error {
	_, found, err := operation.inspectBuilderVolume(ctx)
	if err != nil {
		return err
	}
	if found {
		return workspaceMissingWithBuildResources()
	}
	for _, name := range []string{operation.builder + "-client", preparationBuilderNode(operation.builder)} {
		result, err := operation.run(ctx, cleanupTimeout, "container", "ls", "--all", "--quiet", "--no-trunc",
			"--filter", "name=^/"+name+"$")
		if err != nil {
			return err
		}
		if len(bytes.TrimSpace(result.Stdout)) != 0 {
			return workspaceMissingWithBuildResources()
		}
	}
	for _, tag := range operation.ownedTags {
		result, err := operation.run(ctx, cleanupTimeout, "image", "ls", "--quiet", "--no-trunc", tag)
		if err != nil {
			return err
		}
		if len(bytes.TrimSpace(result.Stdout)) != 0 {
			return workspaceMissingWithBuildResources()
		}
	}
	return nil
}

func workspaceMissingWithBuildResources() error {
	return errs.New(
		errs.KindStateConflict,
		"Software preparation workspace is unavailable while Docker still has build resources. Restore the workspace before retrying cleanup.",
	)
}
