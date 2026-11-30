package softwarepreparation

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

const workspaceTestOperationID = "op_01ARZ3NDEKTSV4RRFFQ69G5FAV"

// PKG-09: changing the preparation root must not rebuild an operation whose
// cleanup authority remains in the original application storage root.
func TestPrepareRejectsOperationWorkspaceInOriginalRoot(t *testing.T) {
	applicationRoot := t.TempDir()
	preparationRoot := t.TempDir()
	commands := runner.NewFake()
	preparer, err := NewPreparerWithConsole(commands, applicationRoot, nil, preparationRoot)
	if err != nil {
		t.Fatal(err)
	}
	originalWorkspace := filepath.Join(applicationRoot, ".software-preparation-"+workspaceTestOperationID)
	if err := os.Mkdir(originalWorkspace, 0o700); err != nil {
		t.Fatal(err)
	}
	reported := false
	_, err = preparer.Prepare(
		t.Context(),
		workspaceTestInput(),
		func(context.Context, Progress) error { reported = true; return nil },
		directOperationObserver{},
	)
	if err == nil {
		t.Fatal("Prepare accepted an operation workspace from the original root")
	}
	if reported || len(commands.Calls) != 0 {
		t.Fatalf("Prepare started existing work: reported=%t commands=%d", reported, len(commands.Calls))
	}
	if _, err := os.Lstat(filepath.Join(preparationRoot, filepath.Base(originalWorkspace))); !os.IsNotExist(err) {
		t.Fatalf("Prepare created a second operation workspace: %v", err)
	}
}

// PKG-09: two workspaces with the same exact operation identity are ambiguous;
// reconciliation must fail before choosing either cleanup owner.
func TestReconcileRejectsDuplicatedOperationWorkspace(t *testing.T) {
	applicationRoot := t.TempDir()
	preparationRoot := t.TempDir()
	preparer, err := NewPreparerWithConsole(runner.NewFake(), applicationRoot, nil, preparationRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, root := range []string{applicationRoot, preparationRoot} {
		if err := os.Mkdir(filepath.Join(root, ".software-preparation-"+workspaceTestOperationID), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := preparer.Reconcile(t.Context(), workspaceTestInput(), Result{}); err == nil {
		t.Fatal("Reconcile chose one of two operation workspaces")
	}
}

// PKG-09: an optional workspace may be unavailable at startup, but no operation
// may proceed until the configured Controller-owned directory is present.
func TestOptionalWorkspaceAvailabilityIsOperationScoped(t *testing.T) {
	applicationRoot := t.TempDir()
	preparationRoot := filepath.Join(t.TempDir(), "not-mounted")
	preparer, err := NewPreparerWithConsole(runner.NewFake(), applicationRoot, nil, preparationRoot)
	if err != nil {
		t.Fatalf("constructor rejected unavailable optional workspace: %v", err)
	}
	if err := preparer.validateWorkspaceRoots(); err == nil {
		t.Fatal("operation accepted unavailable optional workspace")
	}
}

func workspaceTestInput() Input {
	return Input{
		OperationID: workspaceTestOperationID,
		Source: ResolvedSource{
			Selection: SelectionAgent, SourceKind: SourceRef, OriginalRef: "main",
			ResolvedSHA: strings.Repeat("a", 40), CommitTime: time.Unix(1, 0).UTC(), Platform: HostPlatform(),
		},
	}
}

type directOperationObserver struct{}

func (directOperationObserver) Run(
	ctx context.Context,
	_ string,
	run func(context.Context) error,
) error {
	return run(ctx)
}
