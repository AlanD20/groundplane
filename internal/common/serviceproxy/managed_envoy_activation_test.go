package serviceproxy

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestManagedEnvoyActivationRetainsNewerRouteWhenAnOldExecArrives(t *testing.T) {
	root := t.TempDir()
	path := func(name string) string { return filepath.Join(root, name+".json") }
	store := func(name, value string) {
		t.Helper()
		if err := os.WriteFile(path(name), []byte(value+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	source := func(revision string) RuntimeSource {
		return RuntimeSource{Content: []byte("listener\nclusters " + revision + "\nrouting " + revision + "\n")}
	}
	first, err := PrepareManagedEnvoyActivation(source("original"), source("candidate"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := PrepareManagedEnvoyActivation(source("candidate"), source("rollback"))
	if err != nil {
		t.Fatal(err)
	}
	commands := runner.New(slog.Default())
	apply := func(activation Activation, wantOK bool) {
		t.Helper()
		args := append([]string(nil), activation.Command[1:]...)
		// Isolate the real procedure from container and host runtime files.
		quoted := "'" + strings.ReplaceAll(root, "'", "'\"'\"'") + "'"
		args[len(args)-1] = strings.Replace(args[len(args)-1], "root="+EnvoyRuntimeDirectory, "root="+quoted, 1)
		result, err := commands.Run(t.Context(), runner.RunCmdOpts{
			Name: activation.Command[0], Args: args, Stdin: activation.Input, Timeout: 20 * time.Second, CaptureLimitBytes: 4096,
		})
		if (err == nil && result.ExitCode == 0) != wantOK {
			t.Fatalf("unexpected activation result: %v, %d, %s", err, result.ExitCode, result.Stderr)
		}
	}
	assert := func(name, value string) {
		t.Helper()
		got, err := os.ReadFile(path(name))
		if err != nil || !bytes.Equal(got, []byte(value+"\n")) {
			t.Fatalf("%s = %q, wanted %q, err=%v", name, got, value, err)
		}
	}
	store("bootstrap", "listener")
	store("clusters", "clusters original")
	store("routing", "routing candidate")
	apply(first, true) // resume after only the routing rename
	assert("clusters", "clusters candidate")
	assert("routing", "routing candidate")
	apply(first, true) // duplicate exact retry
	apply(second, true)
	apply(first, false) // older Docker exec arrived after rollback
	assert("clusters", "clusters rollback")
	assert("routing", "routing rollback")
	assert("bootstrap", "listener")
}
