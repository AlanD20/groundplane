package repositorybuilder

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

const leaseFile = "build.lease"

type buildState struct {
	root *os.Root
	lock *os.File
}

func (builder *Builder) validateStateRoot() error {
	info, err := os.Lstat(builder.config.StateRoot)
	if err != nil || !info.IsDir() || !rootOwned(info, 0o077) || !canonicalPath(builder.config.StateRoot) {
		return isolationUnavailable()
	}
	return nil
}

func (builder *Builder) lockState(ctx context.Context) (*buildState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := builder.validateStateRoot(); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(builder.config.StateRoot)
	if err != nil {
		return nil, stateConflict()
	}
	lock, err := root.OpenFile("builder.lock", os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0o600)
	if err != nil {
		_ = root.Close()
		return nil, stateConflict()
	}
	info, statErr := lock.Stat()
	if statErr != nil || !info.Mode().IsRegular() || !rootOwned(info, 0o077) ||
		unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB) != nil {
		_ = lock.Close()
		_ = root.Close()
		return nil, stateConflict()
	}
	return &buildState{root: root, lock: lock}, nil
}

func (state *buildState) close() {
	_ = state.lock.Close() // Closing this descriptor releases its flock.
	_ = state.root.Close()
}

func (state *buildState) owner() (string, error) {
	file, err := state.root.OpenFile(leaseFile, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", stateConflict()
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || !rootOwned(info, 0o077) || info.Size() == 0 || info.Size() > 256 {
		return "", stateConflict()
	}
	body, err := io.ReadAll(io.LimitReader(file, 257))
	if err != nil || int64(len(body)) != info.Size() {
		return "", stateConflict()
	}
	return string(body), nil
}

func (state *buildState) claim(plan buildPlan) error {
	owner, err := state.owner()
	if err != nil || owner != "" {
		return stateConflict()
	}
	file, err := os.CreateTemp(state.root.Name(), ".builder-lease-")
	if err != nil {
		return stateConflict()
	}
	name := filepath.Base(file.Name())
	defer func() { _ = state.root.Remove(name) }()
	_, writeErr := io.WriteString(file, plan.description)
	syncErr := file.Sync()
	closeErr := file.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil || state.root.Link(name, leaseFile) != nil {
		return stateConflict()
	}
	return state.sync()
}

func (state *buildState) release(plan buildPlan) error {
	owner, err := state.owner()
	if err != nil || owner != plan.description {
		return stateConflict()
	}
	info, err := state.root.Lstat(plan.key)
	if err == nil {
		if !info.IsDir() || !rootOwned(info, 0o077) {
			return stateConflict()
		}
		if err := removeSpool(state.root, plan.key); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return stateConflict()
	}
	if err := state.root.Remove(leaseFile); err != nil {
		return stateConflict()
	}
	return state.sync()
}

func removeSpool(root *os.Root, key string) error {
	directory, err := root.OpenFile(key, unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return stateConflict()
	}
	defer directory.Close()
	entries, err := directory.ReadDir(4)
	if (err != nil && !errors.Is(err, io.EOF)) || len(entries) > 3 {
		return stateConflict()
	}
	// BuildKit's trusted client creates anonymous-token seed files in its
	// private DOCKER_CONFIG. Validate the whole spool before removing anything.
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			return stateConflict()
		}
		switch entry.Name() {
		case outputName:
			if !rootOwned(info, 0o022) {
				return stateConflict()
			}
		case ".token_seed", ".token_seed.lock":
			if !rootOwned(info, 0o077) || info.Mode() != 0o600 {
				return stateConflict()
			}
		default:
			return stateConflict()
		}
	}
	for _, entry := range entries {
		if err := root.Remove(filepath.Join(key, entry.Name())); err != nil {
			return stateConflict()
		}
	}
	if err := root.Remove(key); err != nil {
		return stateConflict()
	}
	return nil
}

func (state *buildState) sync() error {
	file, err := state.root.Open(".")
	if err != nil {
		return stateConflict()
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		return stateConflict()
	}
	return nil
}

func (builder *Builder) proveAbsent(ctx context.Context, root *os.Root, plan buildPlan) error {
	state, err := builder.observe(ctx, plan)
	if err != nil || !state.absent() || !quiescentCgroup(plan) {
		return stateConflict()
	}
	if _, err := root.Lstat(plan.key); !errors.Is(err, os.ErrNotExist) {
		return stateConflict()
	}
	return nil
}

func (builder *Builder) stop(ctx context.Context, plan buildPlan) error {
	state, err := builder.observe(ctx, plan)
	if err != nil {
		return err
	}
	if !state.absent() && !state.terminal() {
		result, stopErr := builder.command(ctx, systemctl, []string{"stop", "--", plan.unit}, controlTimeout)
		state, err = builder.observe(ctx, plan)
		if err != nil {
			return err
		}
		if !state.absent() && !state.terminal() && (stopErr != nil || result.ExitCode != 0) {
			return buildFailure(ctx, "managed image build unit could not be stopped")
		}
	}
	if !state.quiescent(plan) {
		return stateConflict()
	}
	if state.activeState == "failed" {
		// systemd can retain a stopped transient unit in failed state. Clear
		// only this observed attempt, after proving its process group is empty.
		_, _ = builder.command(ctx, systemctl, []string{"reset-failed", "--", plan.unit}, controlTimeout)
		state, err = builder.observe(ctx, plan)
		if err != nil {
			return err
		}
		if state.activeState == "failed" || !state.quiescent(plan) {
			return stateConflict()
		}
	}
	return ctx.Err()
}

func (state unitState) terminal() bool {
	return state.activeState == "inactive" || state.activeState == "failed"
}

func (state unitState) quiescent(plan buildPlan) bool {
	expectedCgroup := "/" + managedSlice + "/" + plan.unit
	return (state.absent() || (state.terminal() && state.mainPID == "0" &&
		(state.cgroup == "" || state.cgroup == expectedCgroup))) && quiescentCgroup(plan)
}

func quiescentCgroup(plan buildPlan) bool {
	body, err := os.ReadFile(filepath.Join(cgroupRoot, managedSlice, plan.unit, "cgroup.events"))
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	if err != nil {
		return false
	}
	for line := range strings.SplitSeq(string(body), "\n") {
		if line == "populated 0" {
			return true
		}
	}
	return false
}
