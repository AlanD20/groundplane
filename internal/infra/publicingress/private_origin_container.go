package publicingress

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
	"golang.org/x/sys/unix"
)

const (
	privateOriginHostRoot = "/var/lib/groundplane/agent/private-origin"
	privateOriginRole     = "public-ingress-private-origin"
	privateOriginOwner    = "io.groundplane.private-origin.binding"
	privateOriginBinary   = "/usr/local/bin/groundplane-agent"
)

// PrivateOriginContainerPolicy comes from the approved destination Host. Its
// binding must match the credentials and listener staged in the Host state.
type PrivateOriginContainerPolicy struct {
	HostID  string
	Image   string
	Binding PrivateOriginBinding
}

func PrivateOriginHostStateRoot(hostID string) (string, error) {
	if ids.Validate(ids.KindHost, hostID) != nil {
		return "", errs.New(errs.KindValidationFailed, "private origin requires an exact Host identity")
	}
	return filepath.Join(privateOriginHostRoot, hostID), nil
}

// EnsurePrivateOriginContainer provisions the exact local runtime once and
// resumes it if stopped. Drift always requires separate operator recovery.
func EnsurePrivateOriginContainer(ctx context.Context, policy PrivateOriginContainerPolicy) (string, error) {
	return checkPrivateOriginContainer(ctx, policy, ensurePrivateOrigin)
}

// InspectPrivateOriginContainer observes the running runtime without mutating
// Docker. Use an authenticated origin challenge to prove readiness separately.
func InspectPrivateOriginContainer(ctx context.Context, policy PrivateOriginContainerPolicy) (string, error) {
	return checkPrivateOriginContainer(ctx, policy, inspectRunningOrigin)
}

type privateOriginContainerMode uint8

const (
	inspectRunningOrigin privateOriginContainerMode = iota
	inspectNeutralOrigin
	ensurePrivateOrigin
	ensureNeutralOrigin
)

func checkPrivateOriginContainer(
	ctx context.Context,
	policy PrivateOriginContainerPolicy,
	mode privateOriginContainerMode,
) (string, error) {
	path, err := PrivateOriginHostStateRoot(policy.HostID)
	if err != nil || !imageref.IsDigestPinned(policy.Image) || !validPrivateOrigin(policy.Binding.Listen) {
		return "", errs.New(errs.KindValidationFailed, "private origin requires a pinned image and exact Host binding")
	}
	var parent unix.Stat_t
	if err := unix.Lstat(privateOriginHostRoot, &parent); err != nil || parent.Uid != 0 ||
		parent.Mode&(unix.S_IFMT|0o777) != unix.S_IFDIR|0o700 {
		return "", conflict("private origin state parent is not a private root-owned directory")
	}
	directory, err := (&Store{stateRoot: path}).open(ctx)
	if err != nil {
		return "", err
	}
	defer directory.close()
	return checkPrivateOriginContainerInState(ctx, directory, policy, path, mode)
}

func checkPrivateOriginContainerInState(
	ctx context.Context,
	directory *stateDirectory,
	policy PrivateOriginContainerPolicy,
	path string,
	mode privateOriginContainerMode,
) (string, error) {
	if mode == ensureNeutralOrigin {
		manifest, observed, err := readOriginManifest(directory)
		if err != nil {
			return "", err
		}
		if !isNeutralPrivateOrigin(manifest) {
			if observed.Generation > 0 {
				mode = inspectRunningOrigin
			} else {
				return "", conflict("private origin lost its bootstrapped journal")
			}
		}
	}
	identity, err := privateOriginBindingIdentity(ctx, directory, policy.Binding)
	if err != nil {
		return "", err
	}
	listeners := []netip.AddrPort{policy.Binding.Listen}
	if err := verifyLocalAddresses(listeners); err != nil {
		return "", err
	}
	engine, err := client.New(client.WithHost(hostDockerSocket))
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	defer engine.Close()
	image, err := engine.ImageInspect(ctx, policy.Image)
	if err != nil || !strings.HasPrefix(image.ID, "sha256:") ||
		!validRuntimeID(strings.TrimPrefix(image.ID, "sha256:")) || image.Config == nil ||
		len(image.Config.Volumes) != 0 || image.Config.Healthcheck != nil {
		return "", conflict("private origin requires the exact installed image without implicit mounts or procedures")
	}
	env, err := privateOriginImageEnv(image.Config.Env)
	if err != nil {
		return "", err
	}
	wanted := privateOriginContainerOptions(policy.HostID, image.ID, path, identity, env)
	if mode == ensurePrivateOrigin || mode == ensureNeutralOrigin {
		return ensurePrivateOriginContainer(ctx, engine, wanted, func() error {
			return verifyPortsAvailable(ctx, engine, listeners)
		})
	}
	if mode == inspectNeutralOrigin {
		observed, err := inspectPrivateOrigin(ctx, engine, wanted)
		return observed.ID, err
	}
	return inspectRunningPrivateOrigin(ctx, engine, wanted, "")
}

func privateOriginBindingIdentity(ctx context.Context, directory *stateDirectory, expected PrivateOriginBinding,
) (string, error) {
	var stat unix.Stat_t
	if err := unix.Fstat(int(directory.file.Fd()), &stat); err != nil || stat.Uid != 0 {
		return "", conflict("private origin state directory is not owned by root")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	binding, certificate, roots, err := loadPrivateOriginBinding(directory.root)
	if err != nil || binding != expected || binding.Listen.Addr() == binding.EdgeAddress {
		return "", conflict("private origin staged binding differs from its approved Host policy")
	}
	peer := PrivateRelayPeer{Address: binding.EdgeAddress, DNSName: binding.EdgeDNSName, SPKIHash: binding.EdgeSPKI}
	if _, err := privateRelayTLS(certificate, roots, peer, true); err != nil {
		return "", err
	}
	if _, err := OpenPrivateOriginJournal(directory.root); err != nil {
		return "", err
	}
	// Seal only public configuration and the mounted directory identity. The
	// key stays in the private directory and is never exported or hashed here.
	digest := sha256.New()
	fmt.Fprintf(digest, "groundplane-private-origin/v1\n%d\n%d\n", stat.Dev, stat.Ino)
	for _, name := range []string{"binding.json", "origin.pem", "edge-roots.pem"} {
		raw, found, err := directory.read(name, 64<<10)
		if err != nil || !found {
			return "", conflict("private origin public binding changed during inspection")
		}
		sum := sha256.Sum256(raw)
		digest.Write(sum[:])
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func privateOriginImageEnv(inherited []string) ([]string, error) {
	// Docker merges the image environment with the creation request. Clear its
	// stock CLI socket address and retain only the approved release defaults.
	env := []string{"DOCKER_HOST="}
	for _, entry := range inherited {
		name, _, _ := strings.Cut(entry, "=")
		switch name {
		case "DOCKER_HOST":
			continue
		case "DOCKER_COMPOSE_VERSION", "HOME", "PATH", "TMPDIR":
			env = append(env, entry)
		default:
			return nil, conflict("private origin image introduces an unexpected environment variable")
		}
	}
	return env, nil
}

func privateOriginContainerOptions(
	hostID, imageID, path, bindingID string,
	env []string,
) client.ContainerCreateOptions {
	return client.ContainerCreateOptions{
		Name: "gp-private-origin-" + strings.ToLower(hostID),
		Config: &container.Config{
			Image: imageID, User: "0:0", Entrypoint: []string{privateOriginBinary}, Cmd: []string{PrivateOriginArgument},
			WorkingDir: "/", Env: env,
			Labels: map[string]string{roleLabel: privateOriginRole, hostLabel: hostID, privateOriginOwner: bindingID},
		},
		HostConfig: &container.HostConfig{
			NetworkMode: "host", IpcMode: "private", ReadonlyRootfs: true, Init: new(false),
			RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyUnlessStopped},
			CapDrop:       []string{"ALL"}, SecurityOpt: []string{"no-new-privileges"},
			Mounts: []mount.Mount{{
				Type: mount.TypeBind, Source: path, Target: PrivateOriginStateRoot, ReadOnly: true,
				BindOptions: &mount.BindOptions{NonRecursive: true, Propagation: mount.PropagationRPrivate},
			}},
		},
	}
}

type privateOriginEngine interface {
	ContainerInspect(context.Context, string, client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerCreate(context.Context, client.ContainerCreateOptions) (client.ContainerCreateResult, error)
	ContainerStart(context.Context, string, client.ContainerStartOptions) (client.ContainerStartResult, error)
}

func inspectPrivateOrigin(ctx context.Context, engine privateOriginEngine, wanted client.ContainerCreateOptions,
) (container.InspectResponse, error) {
	result, err := engine.ContainerInspect(ctx, wanted.Name, client.ContainerInspectOptions{})
	if errdefs.IsNotFound(err) {
		return container.InspectResponse{}, nil
	}
	if err != nil {
		return container.InspectResponse{}, provisionError(ctx, "inspect the private origin", err)
	}
	if !matchingPrivateOrigin(result.Container, wanted) {
		return container.InspectResponse{}, conflict("private origin has drifted from its captured installation")
	}
	return result.Container, nil
}

func ensurePrivateOriginContainer(ctx context.Context, engine privateOriginEngine, wanted client.ContainerCreateOptions,
	checkPorts func() error,
) (string, error) {
	observed, err := inspectPrivateOrigin(ctx, engine, wanted)
	if err != nil {
		return "", err
	}
	if observed.ID != "" && observed.State.Running {
		return observed.ID, nil
	}
	if err := checkPorts(); err != nil {
		return "", err
	}
	if observed.ID == "" {
		result, err := engine.ContainerCreate(ctx, wanted)
		if err != nil {
			return "", provisionError(ctx, "create the private origin", err)
		}
		observed, err = inspectPrivateOrigin(ctx, engine, wanted)
		if err != nil || observed.ID == "" || observed.ID != result.ID {
			return "", conflict("created private origin does not have captured ownership")
		}
	}
	if _, err := engine.ContainerStart(ctx, observed.ID, client.ContainerStartOptions{}); err != nil {
		return "", provisionError(ctx, "start the private origin", err)
	}
	return inspectRunningPrivateOrigin(ctx, engine, wanted, observed.ID)
}

func inspectRunningPrivateOrigin(ctx context.Context, engine privateOriginEngine, wanted client.ContainerCreateOptions,
	expectedID string,
) (string, error) {
	observed, err := inspectPrivateOrigin(ctx, engine, wanted)
	if err != nil {
		return "", err
	}
	if observed.ID == "" || !observed.State.Running || expectedID != "" && observed.ID != expectedID {
		return "", conflict("the captured private origin is not running")
	}
	return observed.ID, nil
}

func matchingPrivateOrigin(observed container.InspectResponse, wanted client.ContainerCreateOptions) bool {
	config, host, state := observed.Config, observed.HostConfig, observed.State
	if config == nil || host == nil || state == nil || !validRuntimeID(observed.ID) ||
		observed.Name != "/"+wanted.Name || observed.Image != wanted.Config.Image ||
		observed.Path != privateOriginBinary || !slices.Equal(observed.Args, wanted.Config.Cmd) ||
		state.Paused || state.Dead || state.Restarting || state.Running != (state.Status == container.StateRunning) ||
		!state.Running && state.Status != container.StateCreated && state.Status != container.StateExited {
		return false
	}
	if config.User != wanted.Config.User || config.WorkingDir != wanted.Config.WorkingDir ||
		!slices.Equal(config.Entrypoint, wanted.Config.Entrypoint) || !slices.Equal(config.Cmd, wanted.Config.Cmd) ||
		!slices.Equal(slices.Sorted(slices.Values(config.Env)), slices.Sorted(slices.Values(wanted.Config.Env))) ||
		config.Labels[roleLabel] != privateOriginRole || config.Labels[hostLabel] != wanted.Config.Labels[hostLabel] ||
		config.Labels[privateOriginOwner] != wanted.Config.Labels[privateOriginOwner] ||
		config.OpenStdin || config.Tty || len(config.Volumes) != 0 || config.Healthcheck != nil {
		return false
	}
	return matchingPrivateOriginIsolation(host, wanted.HostConfig) && matchingPrivateOriginMount(observed, wanted)
}

func matchingPrivateOriginIsolation(host, wanted *container.HostConfig) bool {
	return host.ReadonlyRootfs && !host.Privileged && !host.PublishAllPorts && !host.AutoRemove &&
		host.NetworkMode == wanted.NetworkMode && host.IpcMode == wanted.IpcMode && host.PidMode == "" &&
		host.UTSMode == "" && host.UsernsMode == "" && host.RestartPolicy == wanted.RestartPolicy &&
		host.Init != nil && !*host.Init && len(host.PortBindings) == 0 && len(host.CapAdd) == 0 &&
		slices.Equal(host.CapDrop, wanted.CapDrop) && slices.Equal(host.SecurityOpt, wanted.SecurityOpt) &&
		len(host.Binds) == 0 && len(host.VolumesFrom) == 0 && len(host.Tmpfs) == 0 && len(host.GroupAdd) == 0 &&
		len(host.Devices) == 0 && len(host.DeviceRequests) == 0 && len(host.DeviceCgroupRules) == 0
}

func matchingPrivateOriginMount(observed container.InspectResponse, wanted client.ContainerCreateOptions) bool {
	if len(observed.Mounts) != 1 || len(observed.HostConfig.Mounts) != 1 {
		return false
	}
	volume, configured, expected := observed.Mounts[0], observed.HostConfig.Mounts[0], wanted.HostConfig.Mounts[0]
	return volume.Type == expected.Type && volume.Source == expected.Source && volume.Destination == expected.Target &&
		volume.Propagation == mount.PropagationRPrivate && !volume.RW && configured.Type == expected.Type &&
		configured.Source == expected.Source && configured.Target == expected.Target && configured.ReadOnly &&
		configured.BindOptions != nil && *configured.BindOptions == *expected.BindOptions
}
