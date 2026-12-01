package repositorybuilder

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

const (
	systemctl      = "/usr/bin/systemctl"
	systemdRun     = "/usr/bin/systemd-run"
	rootlesskit    = "/usr/bin/rootlesskit"
	prlimit        = "/usr/bin/prlimit"
	cgroupRoot     = "/sys/fs/cgroup"
	startupTimeout = 20 * time.Second
)

// ValidateHost checks local prerequisites. Execution also proves the active
// unit's kernel budgets and filtering before transferring a build context.
func (builder *Builder) ValidateHost(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if os.Geteuid() != 0 {
		return isolationUnavailable()
	}
	if err := builder.validateStateRoot(); err != nil {
		return err
	}
	for _, command := range []string{systemctl, systemdRun, rootlesskit, builder.config.BPFTool, prlimit,
		"/usr/bin/slirp4netns", builder.config.Buildkitd, builder.config.Buildctl} {
		if !trustedTool(command) {
			return isolationUnavailable()
		}
	}
	account, err := user.Lookup(builder.config.User)
	if err != nil || account.Uid == "0" || account.Gid == "0" || account.Username != builder.config.User {
		return isolationUnavailable()
	}
	groups, err := account.GroupIds()
	if err != nil || len(groups) != 1 || groups[0] != account.Gid {
		return isolationUnavailable()
	}
	group, err := strconv.ParseUint(account.Gid, 10, 32)
	if err != nil || group == 0 || !trustedMappingHelpers(builder.mappingHelperPath(), uint32(group)) {
		return isolationUnavailable()
	}
	addresses, err := net.InterfaceAddrs()
	if err != nil {
		return isolationUnavailable()
	}
	for _, address := range addresses {
		prefix, err := netip.ParsePrefix(address.String())
		if err != nil || !prefixMatches(prefix.Addr().Unmap(), builder.config.Denied) {
			return isolationUnavailable()
		}
	}
	var filesystem unix.Statfs_t
	if err := unix.Statfs(cgroupRoot, &filesystem); err != nil || filesystem.Type != unix.CGROUP2_SUPER_MAGIC {
		return isolationUnavailable()
	}
	return nil
}

func (builder *Builder) command(
	ctx context.Context,
	name string,
	args []string,
	timeout time.Duration,
) (runner.Result, error) {
	return builder.commands.Run(ctx, runner.RunCmdOpts{
		Name: name, Args: args, ReplaceEnv: true, Env: []string{"LANG=C", "LC_ALL=C", "PATH=/usr/bin:/bin"},
		Timeout: timeout, CaptureLimitBytes: 64 << 10,
	})
}

func (builder *Builder) start(ctx context.Context, plan buildPlan) error {
	state, err := builder.observe(ctx, plan)
	if err != nil {
		return err
	}
	if !state.absent() {
		return stateConflict()
	}
	result, err := builder.command(ctx, systemdRun, builder.startArgs(plan), controlTimeout)
	if err != nil || result.ExitCode != 0 {
		return buildFailure(ctx, "managed image build isolation could not start")
	}
	ready, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		state, err = builder.observe(ready, plan)
		if err != nil {
			return err
		}
		if state.active() {
			if info, err := os.Lstat(plan.socket); err == nil && info.Mode()&os.ModeSocket != 0 {
				return builder.verifyActive(ready, plan, state)
			}
		}
		if state.absent() || state.activeState == "failed" || state.activeState == "inactive" {
			return isolationUnavailable()
		}
		select {
		case <-ready.Done():
			return buildFailure(ctx, "managed image build isolation did not become ready")
		case <-ticker.C:
		}
	}
}

func (builder *Builder) startArgs(plan buildPlan) []string {
	config := builder.config
	networks := make([]string, len(config.Denied))
	for index, prefix := range config.Denied {
		networks[index] = prefix.String()
	}
	return []string{
		"--quiet", "--unit=" + plan.unit, "--slice=" + managedSlice,
		"--description=" + plan.description,
		"--property=Type=exec", "--property=User=" + config.User,
		"--property=RuntimeDirectory=" + plan.key, "--property=RuntimeDirectoryMode=0700",
		"--property=RuntimeMaxSec=" + strconv.FormatInt(int64(config.Timeout/time.Second), 10),
		"--property=CPUQuota=" + strconv.FormatInt(config.CPUPercent, 10) + "%",
		"--property=MemoryMax=" + strconv.FormatInt(config.MemoryBytes, 10), "--property=MemorySwapMax=0",
		"--property=TasksMax=" + strconv.Itoa(maxBuildPIDs),
		"--property=TemporaryFileSystem=/tmp:rw,nodev,nosuid,mode=1777,size=" + strconv.FormatInt(
			config.StorageBytes,
			10,
		) +
			",nr_inodes=" + strconv.Itoa(
			maxBuildInodes,
		),
		"--property=PrivateMounts=yes", "--property=ProtectSystem=strict", "--property=ProtectHome=yes",
		// Locked host proc submounts prevent a user namespace from mounting its
		// own complete proc. Keep sysfs read-only and deny kernel log access
		// without adding proc submounts to the trusted outer launcher.
		"--property=ProtectControlGroups=yes", "--property=ReadOnlyPaths=/sys",
		"--property=ProtectKernelModules=yes", "--property=ProtectProc=invisible",
		"--property=SystemCallFilter=~syslog", "--property=SystemCallErrorNumber=EPERM",
		"--property=InaccessiblePaths=-/run/docker.sock -/run/containerd -/run/groundplane -/etc/groundplane -/var/lib/groundplane -/dev/kmsg",
		"--property=CapabilityBoundingSet=CAP_SETUID CAP_SETGID",
		"--property=DevicePolicy=closed", "--property=DeviceAllow=/dev/net/tun rw",
		"--property=KillMode=control-group", "--property=TimeoutStopSec=5", "--property=UMask=0077",
		"--property=StandardOutput=null", "--property=StandardError=null",
		"--property=IPAddressDeny=" + strings.Join(networks, " "),
		"--", "/usr/bin/env", "-i", "PATH=" + builder.mappingHelperPath() + ":" + filepath.Dir(config.Buildkitd) + ":/usr/bin:/bin", "LANG=C",
		"HOME=/tmp/home", "TMPDIR=/tmp", "XDG_RUNTIME_DIR=" + filepath.Dir(plan.socket), "USER=" + config.User,
		rootlesskit, "--net=slirp4netns", "--disable-host-loopback", "--copy-up=/etc", "--pidns", "--reaper=true",
		"--state-dir=" + filepath.Join(filepath.Dir(plan.socket), "rootlesskit"),
		"/bin/sh", "-eu", "-c", `self_pidns=$(readlink /proc/self/ns/pid)
init_pidns=$(readlink /proc/1/ns/pid)
test "$self_pidns" = "$init_pidns"
mkdir -m 700 -p /tmp/home
rm -f -- /etc/resolv.conf
printf 'nameserver %s\n' "$1" > /etc/resolv.conf
printf '%s\n' '[frontend."gateway.v0"]' 'enabled = false' > /tmp/groundplane-buildkitd.toml
shift
exec "$@"`, "groundplane-repository-builder", config.Resolver.String(),
		config.Buildkitd, "--config=/tmp/groundplane-buildkitd.toml", "--addr=unix://" + plan.socket, "--root=/tmp/buildkit",
		"--rootless", "--oci-worker=true", "--containerd-worker=false", "--oci-worker-snapshotter=native",
		"--oci-worker-no-process-sandbox=false", "--oci-max-parallelism=4",
	}
}

type unitState struct {
	loadState, activeState, cgroup string
	addressAllow, addressDeny      string
	mainPID                        string
}

func (state unitState) absent() bool { return state.loadState == "not-found" }
func (state unitState) active() bool { return state.activeState == "active" }

func (builder *Builder) observe(ctx context.Context, plan buildPlan) (unitState, error) {
	result, err := builder.command(ctx, systemctl, []string{
		"show", "--property=Id,LoadState,ActiveState,Description,User,ControlGroup,MainPID,IPAddressAllow,IPAddressDeny",
		"--", plan.unit,
	}, controlTimeout)
	fields := systemdFields(result.Stdout)
	if ctx.Err() == nil && fields["LoadState"] == "not-found" && fields["Id"] == plan.unit {
		return unitState{loadState: "not-found"}, nil
	}
	if err != nil {
		return unitState{}, buildFailure(ctx, "managed image build unit could not be inspected")
	}
	if result.ExitCode != 0 || fields["Id"] != plan.unit || fields["LoadState"] != "loaded" ||
		fields["Description"] != plan.description || fields["User"] != builder.config.User {
		return unitState{}, stateConflict()
	}
	return unitState{
		loadState: fields["LoadState"], activeState: fields["ActiveState"], cgroup: fields["ControlGroup"],
		addressAllow: fields["IPAddressAllow"], addressDeny: fields["IPAddressDeny"], mainPID: fields["MainPID"],
	}, nil
}

func (builder *Builder) verifyActive(ctx context.Context, plan buildPlan, state unitState) error {
	if state.cgroup != "/"+managedSlice+"/"+plan.unit || state.addressAllow != "" ||
		!matchesDeniedNetworks(state.addressDeny, builder.config.Denied) {
		return isolationUnavailable()
	}
	for _, ancestor := range []string{"-.slice", managedSlice} {
		result, err := builder.command(
			ctx,
			systemctl,
			[]string{"show", "--property=IPAddressAllow", "--", ancestor},
			controlTimeout,
		)
		if err != nil || result.ExitCode != 0 || strings.TrimSpace(string(result.Stdout)) != "IPAddressAllow=" {
			return isolationUnavailable()
		}
	}
	cgroup := filepath.Join(cgroupRoot, state.cgroup)
	if !verifyKernelBudgets(cgroup, builder.config) ||
		!verifyTemporaryStorage(state.mainPID, builder.config.StorageBytes) {
		return isolationUnavailable()
	}
	result, err := builder.command(
		ctx,
		builder.config.BPFTool,
		[]string{"--json", "cgroup", "show", cgroup},
		controlTimeout,
	)
	if err != nil || result.ExitCode != 0 || !hasKernelFilters(result.Stdout) {
		return isolationUnavailable()
	}
	return ctx.Err()
}

func systemdFields(body []byte) map[string]string {
	fields := make(map[string]string)
	for line := range strings.SplitSeq(string(body), "\n") {
		if key, value, found := strings.Cut(line, "="); found {
			fields[key] = value
		}
	}
	return fields
}

func matchesDeniedNetworks(body string, denied []netip.Prefix) bool {
	values := strings.Fields(body)
	observed := make([]netip.Prefix, 0, len(values))
	for _, value := range values {
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			return false
		}
		observed = append(observed, prefix)
	}
	for _, prefix := range denied {
		if !networkCovered(prefix, observed) {
			return false
		}
	}
	for _, prefix := range observed {
		if !networkCovered(prefix, denied) {
			return false
		}
	}
	return true
}

func networkCovered(prefix netip.Prefix, networks []netip.Prefix) bool {
	for _, network := range networks {
		if network.Bits() <= prefix.Bits() && network.Contains(prefix.Addr()) {
			return true
		}
	}
	return false
}

func hasKernelFilters(body []byte) bool {
	var programs []struct {
		ID     uint32 `json:"id"`
		Name   string `json:"name"`
		Attach string `json:"attach_type"`
	}
	if json.Unmarshal(body, &programs) != nil {
		return false
	}
	var ingress, egress bool
	for _, program := range programs {
		switch {
		case program.ID != 0 && program.Name == "sd_fw_ingress" &&
			(program.Attach == "ingress" || program.Attach == "cgroup_inet_ingress"):
			ingress = true
		case program.ID != 0 && program.Name == "sd_fw_egress" &&
			(program.Attach == "egress" || program.Attach == "cgroup_inet_egress"):
			egress = true
		}
	}
	return ingress && egress
}

func verifyKernelBudgets(path string, config Config) bool {
	value, err := os.ReadFile(filepath.Join(path, "cpu.max"))
	if err != nil {
		return false
	}
	fields := strings.Fields(string(value))
	if len(fields) != 2 {
		return false
	}
	quota, quotaErr := strconv.ParseInt(fields[0], 10, 32)
	period, periodErr := strconv.ParseInt(fields[1], 10, 32)
	if quotaErr != nil || periodErr != nil || quota <= 0 || period <= 0 || quota*100 > period*config.CPUPercent {
		return false
	}
	return cgroupValue(path, "memory.max", 1, config.MemoryBytes) && cgroupValue(path, "memory.swap.max", 0, 0) &&
		cgroupValue(path, "pids.max", 1, maxBuildPIDs)
}

func cgroupValue(path, name string, minimum, maximum int64) bool {
	value, err := os.ReadFile(filepath.Join(path, name))
	if err != nil {
		return false
	}
	amount, err := strconv.ParseInt(strings.TrimSpace(string(value)), 10, 64)
	return err == nil && amount >= minimum && amount <= maximum
}

func verifyTemporaryStorage(value string, maximum int64) bool {
	pid, err := strconv.ParseInt(value, 10, 32)
	if err != nil || pid <= 1 {
		return false
	}
	var limits unix.Statfs_t
	if err := unix.Statfs(fmt.Sprintf("/proc/%d/root/tmp", pid), &limits); err != nil ||
		limits.Type != unix.TMPFS_MAGIC ||
		limits.Bsize <= 0 ||
		limits.Blocks == 0 {
		return false
	}
	return limits.Blocks <= uint64(maximum/limits.Bsize) && limits.Files > 0 && limits.Files <= maxBuildInodes
}

func trustedTool(path string) bool {
	// Fixed OS programs may be symlinks to another trusted executable, but
	// neither the link nor the target may be replaced by an ordinary user.
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || !trustedParents(filepath.Dir(path)) || !trustedParents(filepath.Dir(resolved)) {
		return false
	}
	info, err := os.Stat(resolved)
	return err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o100 != 0 && rootOwned(info, 0o022)
}

func trustedParents(path string) bool {
	for {
		info, err := os.Stat(path)
		if err != nil || !info.IsDir() || !rootOwned(info, 0o022) {
			return false
		}
		if path == "/" {
			return true
		}
		path = filepath.Dir(path)
	}
}

func prefixMatches(address netip.Addr, denied []netip.Prefix) bool {
	for _, prefix := range denied {
		if prefix.Contains(address) {
			return true
		}
	}
	return false
}

func rootOwned(info os.FileInfo, excluded os.FileMode) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Uid == 0 && info.Mode().Perm()&excluded == 0
}

func isolationUnavailable() error {
	return errs.New(errs.KindStateConflict, "managed image build host isolation could not be verified")
}

func stateConflict() error {
	return errs.New(errs.KindStateConflict, "managed image build runtime identity does not match the captured attempt")
}

func buildFailure(ctx context.Context, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errs.New(errs.KindRequestUnavailable, message)
}
