package operatorrootdisk

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestOperatorRootDiskCleansExactHelperAfterCancellation(t *testing.T) {
	image := "example.test/agent@sha256:" + strings.Repeat("a", 64)
	id := strings.Repeat("b", 64)
	requestID := ids.NewULID()
	fake := runner.NewFake()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fake.RunFunc = func(ctx context.Context, opts runner.RunCmdOpts) (runner.Result, error) {
		switch opts.Args[2] {
		case "run":
			cancel()
			return runner.Result{}, context.Canceled
		case "ls":
			if ctx.Err() != nil || opts.Args[5] != "--filter=label="+ownerLabel+"="+requestID {
				t.Fatal("canceled caller removed the ownership fence from cleanup")
			}
			return runner.Result{Stdout: []byte(id + "\n")}, nil
		case "rm":
			if ctx.Err() != nil || opts.Args[4] != id {
				t.Fatal("cleanup failed to remove the exact helper")
			}
			return runner.Result{}, nil
		default:
			t.Fatalf("unexpected Docker action: %v", opts.Args)
			return runner.Result{}, nil
		}
	}
	if _, err := Execute(ctx, fake, image, requestID); !errors.Is(err, context.Canceled) {
		t.Fatalf("root filesystem worker swallowed caller cancellation: %v", err)
	}
	if len(fake.Calls) != 3 {
		t.Fatalf("expected one launch and an ownership-based cleanup, got %d calls", len(fake.Calls))
	}
}
