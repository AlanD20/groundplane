package repositorybuilder

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestStopClearsOnlyAnOwnedQuiescentFailedUnit(t *testing.T) {
	cases := []struct {
		name     string
		first    string
		pid      string
		cgroup   string
		vanishes bool
		want     string
	}{
		{name: "owned failed", first: "failed", pid: "0", vanishes: true, want: "show,reset-failed,show"},
		{
			name: "stop reports failure after unit exits", first: "active", pid: "0", vanishes: true,
			want: "show,stop,show,reset-failed,show",
		},
		{name: "live pid", first: "failed", pid: "123", want: "show"},
		{name: "foreign cgroup", first: "failed", pid: "0", cgroup: "/other.slice/unit.service", want: "show"},
		{name: "failed unit retained", first: "failed", pid: "0", want: "show,reset-failed,show"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			builder, input := builderFixture(t)
			plan, err := builder.plan(input)
			if err != nil {
				t.Fatal(err)
			}
			state := tc.first
			var calls []string
			builder.commands = &runner.FakeRunner{
				RunFunc: func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
					if call.Name != systemctl || call.Args[len(call.Args)-1] != plan.unit {
						t.Fatalf("cleanup issued an unscoped systemd command: %+v", call.Args)
					}
					action := call.Args[0]
					calls = append(calls, action)
					switch action {
					case "show":
						if state == "not-found" {
							return runner.Result{
								ExitCode: 1,
								Stdout:   []byte("Id=" + plan.unit + "\nLoadState=not-found\n"),
							}, nil
						}
						return runner.Result{Stdout: []byte(strings.Join([]string{
							"Id=" + plan.unit, "LoadState=loaded", "Description=" + plan.description,
							"User=" + builder.config.User, "ActiveState=" + state, "MainPID=" + tc.pid, "ControlGroup=" + tc.cgroup,
						}, "\n"))}, nil
					case "stop":
						state = "failed"
						return runner.Result{ExitCode: 1}, nil
					case "reset-failed":
						if !tc.vanishes {
							return runner.Result{ExitCode: 1}, nil
						}
						state = "not-found"
						return runner.Result{}, nil
					default:
						t.Fatalf("unexpected command %s", action)
						return runner.Result{}, nil
					}
				},
			}
			if err := builder.stop(context.Background(), plan); (err == nil) != tc.vanishes {
				t.Fatalf("stop returned %v", err)
			}
			if got := strings.Join(calls, ","); got != tc.want {
				t.Fatalf("cleanup commands = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestRemoveSpoolPreservesUnexpectedEvidence(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	const key = "attempt"
	if err := root.Mkdir(key, 0o700); err != nil {
		t.Fatal(err)
	}
	unexpected := filepath.Join(key, "unexpected")
	if err := root.WriteFile(unexpected, []byte("retained evidence"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := removeSpool(root, key); err == nil {
		t.Fatal("cleanup accepted unexpected attempt evidence")
	}
	body, err := root.ReadFile(unexpected)
	if err != nil || string(body) != "retained evidence" {
		t.Fatalf("failed cleanup removed or changed evidence: %v", err)
	}
	if err := root.Remove(unexpected); err != nil {
		t.Fatal(err)
	}
	if err := removeSpool(root, key); err != nil {
		t.Fatalf("cleanup rejected an empty attempt: %v", err)
	}
	if _, err := root.Stat(key); !os.IsNotExist(err) {
		t.Fatalf("empty spool remained after cleanup: %v", err)
	}
}
