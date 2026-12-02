package config

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// RemoteAgentSetupDirectory is the single publication point for managed enrollment.
func RemoteAgentSetupDirectory(primary string) string { return primary + ".remote-agent-setup" }

// RemoteAgentCompanionPath selects a complete managed bundle or the operator's
// ordinary companions. A failed setup leaves the operator's files untouched.
func RemoteAgentCompanionPath(ctx context.Context, primary string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	dir := RemoteAgentSetupDirectory(primary)
	_, exists, err := readSetupTrial(dir)
	if err != nil {
		return "", err
	}
	if !exists {
		return primary, nil
	}
	active, err := setupTrialActive(dir)
	if err != nil {
		return "", err
	}
	_, confirmed := os.Stat(filepath.Join(dir, "confirmed"))
	if !active && errors.Is(confirmed, fs.ErrNotExist) {
		return primary, nil
	}
	if confirmed != nil && !errors.Is(confirmed, fs.ErrNotExist) {
		return "", confirmed
	}
	for _, feature := range []string{"remote-agent", "remote-agent-bootstrap"} {
		_, err := os.Lstat(primary + "." + feature + ".yaml")
		if !errors.Is(err, fs.ErrNotExist) {
			return "", errs.New(
				errs.KindStateConflict,
				"Managed Remote Agent setup conflicts with manual configuration",
			)
		}
	}
	return filepath.Join(dir, "controller.yaml"), nil
}

// RemoteAgentSetupActive protects native activation and maintenance while a
// bounded enrollment trial owns the Controller restart.
func RemoteAgentSetupActive(primary string) (bool, error) {
	dir := RemoteAgentSetupDirectory(primary)
	for _, path := range []string{dir + ".pending", dir, dir + ".failed"} {
		active, err := setupTrialActive(path)
		if active || err != nil {
			return active, err
		}
	}
	return false, nil
}

type setupTrial struct {
	Boot     string
	Deadline time.Time
}

func readSetupTrial(path string) (setupTrial, bool, error) {
	var trial setupTrial
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return trial, false, nil
	}
	if err != nil {
		return trial, false, err
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || info.Mode().Perm() != 0o700 || !ok || owner.Uid != uint32(os.Geteuid()) {
		return trial, false, errs.New(errs.KindStateConflict, "Managed Remote Agent setup directory is unsafe")
	}
	raw, err := os.ReadFile(filepath.Join(path, "receipt.json"))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if _, statErr := os.Lstat(path); errors.Is(statErr, fs.ErrNotExist) {
				return trial, false, nil
			}
		}
		return trial, false, err
	}
	if err := json.Unmarshal(raw, &trial); err != nil {
		return trial, false, err
	}
	return trial, true, nil
}

func setupTrialActive(path string) (bool, error) {
	trial, exists, err := readSetupTrial(path)
	if err != nil || !exists {
		return false, err
	}
	for _, marker := range []string{"confirmed", "recovered"} {
		if _, err := os.Lstat(filepath.Join(path, marker)); !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return err == nil && trial.Boot == strings.TrimSpace(string(boot)) && time.Now().Before(trial.Deadline), err
}
