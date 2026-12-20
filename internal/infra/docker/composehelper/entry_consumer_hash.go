package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// Compose config --hash deliberately skips env_file resolution. Resolve first,
// then hash that model so verification includes the values used by compose up.
// The resolved model can contain credentials: keep it bounded and in memory.
func entryConsumerHash(ctx context.Context, taskRunner runner.Runner, artifact *agentpb.ComposeArtifact,
	service string,
) (runner.Result, error) {
	input, err := composeCLIInput(artifact.CanonicalYaml)
	if err != nil {
		return runner.Result{}, err
	}
	defer clear(input)
	prefix := []string{"compose", "--project-name", artifact.ProjectName,
		"--project-directory", composeProjectDirectory(artifact), "--file", "-"}
	resolved, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{
		Name:  DockerExecutable,
		Args:  append(prefix, "config", "--format", "json"),
		Stdin: input, CaptureLimitBytes: 2 * executionplan.MaximumPlanBytes,
	})
	if err != nil {
		return runner.Result{}, err
	}
	defer clear(resolved.Stdout)
	// Compose escapes literal dollars in its rendered configuration so it can
	// be loaded again. Forward the resolved model without another escaping pass.
	return runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{
		Name: DockerExecutable, Args: append(prefix, "config", "--hash", service), Stdin: resolved.Stdout,
	})
}
