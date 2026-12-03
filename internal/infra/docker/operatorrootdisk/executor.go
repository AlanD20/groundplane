// Package operatorrootdisk reads host capacity through an isolated Agent image helper.
package operatorrootdisk

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/imageref"
	contract "github.com/AlanD20/groundplane/internal/common/operatorrootdisk"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	HelperArgument = "operator-root-disk"
	helperMount    = "/run/groundplane/host-root"
	containerPath  = "/usr/local/bin/groundplane-agent"
	dockerPath     = "/usr/local/bin/docker"
	ownerLabel     = "com.groundplane.operator-root-disk"
)

var containerID = regexp.MustCompile("^[a-f0-9]{64}$")

func Execute(ctx context.Context, commands runner.Runner, image, requestID string) (contract.Usage, error) {
	if !imageref.IsDigestPinned(image) || !contract.ValidRequestID(requestID) {
		return contract.Usage{}, errs.New(
			errs.KindValidationFailed,
			"root filesystem helper requires an exact Agent image",
		)
	}
	owner := ownerLabel + "=" + requestID
	result, err := commands.Run(ctx, dockerOptions(8*time.Second,
		"container", "run", "--rm", "--pull=never", "--network=none",
		"--user=65534:65534", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
		"--pids-limit=32", "--memory=48m", "--memory-swap=48m", "--cpus=0.25", "--log-driver=none",
		"--label="+owner, "--name=groundplane-root-disk-"+strings.ToLower(requestID),
		"--mount=type=bind,src=/,dst="+helperMount+",readonly,bind-recursive=disabled",
		"--entrypoint="+containerPath, image, HelperArgument))
	if err != nil {
		return contract.Usage{}, errors.Join(err, removeOwnedHelper(context.WithoutCancel(ctx), commands, owner))
	}
	var usage contract.Usage
	if json.Unmarshal(result.Stdout, &usage) != nil || !usage.Valid() {
		return contract.Usage{}, errs.New(
			errs.KindRequestUnavailable,
			"root filesystem helper returned invalid capacity",
		)
	}
	return usage, nil
}

func removeOwnedHelper(ctx context.Context, commands runner.Runner, owner string) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	result, err := commands.Run(ctx, dockerOptions(0,
		"container", "ls", "--all", "--no-trunc", "--filter=label="+owner, "--format={{.ID}}"))
	if err != nil {
		return err
	}
	id := strings.TrimSpace(string(result.Stdout))
	if id == "" {
		return nil
	}
	if !containerID.MatchString(id) {
		return errs.New(errs.KindStateConflict, "root filesystem helper ownership is ambiguous")
	}
	_, err = commands.Run(ctx, dockerOptions(0, "container", "rm", "--force", id))
	return err
}

func dockerOptions(timeout time.Duration, args ...string) runner.RunCmdOpts {
	return runner.RunCmdOpts{
		Name: dockerPath, Args: append([]string{"--host=unix:///var/run/docker.sock"}, args...),
		Timeout: timeout, CaptureLimitBytes: 512, ReplaceEnv: true, Env: []string{"HOME=/"},
	}
}
