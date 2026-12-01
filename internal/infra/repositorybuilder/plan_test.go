package repositorybuilder

import (
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func builderFixture(t *testing.T) (*Builder, Input) {
	t.Helper()
	config := Config{
		User: "gp-builder", StateRoot: "/var/lib/groundplane/repository-builder",
		Buildctl: "/usr/local/lib/groundplane/buildkit/buildctl", Buildkitd: "/usr/local/lib/groundplane/buildkit/buildkitd",
		BPFTool:  "/usr/local/lib/groundplane/buildkit/bpftool",
		Resolver: netip.MustParseAddr("1.1.1.1"), CPUPercent: 200, MemoryBytes: 2 << 30,
		StorageBytes: 1 << 30, OutputBytes: 512 << 20, Timeout: 10 * time.Minute,
	}
	builder, err := New(config, &runner.FakeRunner{})
	if err != nil {
		t.Fatal(err)
	}
	return builder, Input{
		TaskID: ids.New(
			ids.KindTask,
		), AttemptID: ids.New(ids.KindAttempt), Workspace: "/var/lib/groundplane/task-source",
		Dockerfile: "build/Dockerfile", Context: "web", Stage: "release", Platform: "linux/" + runtime.GOARCH,
		Arguments: map[string]string{"B": "two words; value", "A": "1"},
	}
}

func TestBuildCommandSealsPlatformPathsAndArtifact(t *testing.T) {
	builder, input := builderFixture(t)
	plan, err := builder.plan(input)
	if err != nil {
		t.Fatal(err)
	}
	command := builder.buildCommand(plan)
	for _, required := range []string{
		filepath.Join(cgroupRoot, managedSlice, plan.unit), prlimit, builder.config.Buildctl,
		"--fsize=536870912:536870912", "--addr=unix://" + plan.socket,
		"--frontend=dockerfile.v0", "--local=context=/var/lib/groundplane/task-source/web",
		"--local=dockerfile=/var/lib/groundplane/task-source", "--opt=filename=build/Dockerfile",
		"--opt=platform=" + input.Platform, "--opt=target=release",
		"--output=type=oci,dest=" + filepath.Join(plan.spool, outputName),
	} {
		if !slices.Contains(command.Args, required) {
			t.Fatalf("build command missing %q", required)
		}
	}
	if command.Name != "/bin/sh" || !command.ReplaceEnv || command.Timeout != builder.config.Timeout ||
		command.CaptureLimitBytes <= 0 || !slices.Contains(command.Env, "DOCKER_CONFIG="+plan.spool) ||
		!slices.Equal(
			command.Args[len(command.Args)-2:],
			[]string{"--opt=build-arg:A=1", "--opt=build-arg:B=two words; value"},
		) {
		t.Fatalf("the trusted client did not isolate its output, configuration, or argument values: %+v", command)
	}
	start := builder.startArgs(plan)
	for _, required := range []string{
		"--property=MemoryMax=2147483648", "--property=MemorySwapMax=0", "--property=CPUQuota=200%",
		"--property=RuntimeMaxSec=600", "--property=ProtectControlGroups=yes", "--property=KillMode=control-group",
		"--property=TemporaryFileSystem=/tmp:rw,nodev,nosuid,mode=1777,size=1073741824,nr_inodes=262144",
		"--property=ReadOnlyPaths=/sys", "--property=SystemCallFilter=~syslog", "--pidns", "--reaper=true",
		"--net=slirp4netns", "--disable-host-loopback", "--rootless", "--oci-worker-no-process-sandbox=false",
	} {
		if !slices.Contains(start, required) {
			t.Fatalf("build sandbox missing %q", required)
		}
	}
	for _, argument := range start {
		if strings.Contains(argument, "insecure-entitlement") || strings.Contains(argument, "/task-source") {
			t.Fatalf("sandbox received an insecure entitlement or host source mount: %q", argument)
		}
	}
}

func TestBuildPlanRejectsUnboundPathsAndPolicyOverrides(t *testing.T) {
	builder, source := builderFixture(t)
	for _, change := range []func(*Input){
		func(input *Input) { input.AttemptID = input.TaskID },
		func(input *Input) { input.Workspace = "/unsafe,path" },
		func(input *Input) { input.Dockerfile = "../Dockerfile" },
		func(input *Input) { input.Context = "/etc" },
		func(input *Input) { input.Platform = "linux/386" },
		func(input *Input) { input.Stage = "a\nb" },
		func(input *Input) { input.Arguments = map[string]string{"buildkit_syntax": "untrusted frontend"} },
		func(input *Input) { input.Arguments = map[string]string{"ARG": "line\nbreak"} },
	} {
		input := source
		change(&input)
		if _, err := builder.plan(input); err == nil {
			t.Fatalf("managed builder accepted invalid inputs: %+v", input)
		}
	}
}

func TestKernelBudgetAndFirewallChecksRequireIndependentEvidence(t *testing.T) {
	builder, _ := builderFixture(t)
	const firewall = `[{"id":81,"name":"sd_fw_ingress","attach_type":"cgroup_inet_ingress"},
	{"id":82,"name":"sd_fw_egress","attach_type":"cgroup_inet_egress"}]`
	if !hasKernelFilters([]byte(firewall)) ||
		hasKernelFilters([]byte(`[{"id":81,"name":"sd_fw_ingress","attach_type":"ingress"}]`)) {
		t.Fatal("firewall observation did not require both attachments")
	}
	denied := []netip.Prefix{
		netip.MustParsePrefix("10.0.0.0/8"),
		netip.MustParsePrefix("10.0.0.1/32"),
		netip.MustParsePrefix("::/0"),
	}
	if !matchesDeniedNetworks("::/0 10.0.0.0/8", denied) ||
		matchesDeniedNetworks("10.0.0.0/8", denied) || matchesDeniedNetworks("::/0 10.0.0.0/7", denied) {
		t.Fatal("managed filter did not compare the complete configured network policy")
	}
	path := t.TempDir()
	fields := map[string]string{
		"cpu.max": "200000 100000\n", "memory.max": "2147483648\n", "memory.swap.max": "0\n", "pids.max": "256\n",
	}
	for key, value := range fields {
		if err := os.WriteFile(filepath.Join(path, key), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if !verifyKernelBudgets(path, builder.config) {
		t.Fatal("kernel verification rejected enforced expected CPU, memory, swap, and task budgets")
	}
	if err := os.WriteFile(filepath.Join(path, "memory.max"), []byte("max\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if verifyKernelBudgets(path, builder.config) {
		t.Fatal("kernel verification accepted unbounded memory")
	}
}
