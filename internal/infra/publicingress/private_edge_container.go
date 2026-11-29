package publicingress

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
	"golang.org/x/sys/unix"
)

const (
	privateEdgeHostRoot = "/var/lib/groundplane/agent/private-edge"
	privateEdgeRole     = "public-ingress-private-edge"
	privateEdgeOwner    = "io.groundplane.private-edge.binding"
)

type PrivateEdgeContainerPolicy struct {
	HostID   string
	Image    string
	BridgeID string
	Binding  PrivateEdgeBinding
}

// PrivateEdgeContainerSnapshot identifies the exact running process for a
// closed observation before and after invoking a helper by container ID.
type PrivateEdgeContainerSnapshot struct {
	ID        string
	StartedAt string
	PID       int
}

func PrivateEdgeHostStateRoot(hostID string) (string, error) {
	if ids.Validate(ids.KindHost, hostID) != nil {
		return "", errs.New(errs.KindValidationFailed, "private edge requires an exact Host identity")
	}
	return filepath.Join(privateEdgeHostRoot, hostID), nil
}

// EnsurePrivateEdgeContainer adopts the matching runtime or resumes the same
// stopped instance. It creates only when the managed role is absent.
func EnsurePrivateEdgeContainer(
	ctx context.Context,
	policy PrivateEdgeContainerPolicy,
) (PrivateEdgeContainerSnapshot, error) {
	return checkPrivateEdgeContainer(ctx, policy, ensurePrivateEdge)
}

// InspectPrivateEdgeContainer observes the exact running role without making
// Docker changes. The process's independent probe checks readiness.
func InspectPrivateEdgeContainer(
	ctx context.Context,
	policy PrivateEdgeContainerPolicy,
) (PrivateEdgeContainerSnapshot, error) {
	return checkPrivateEdgeContainer(ctx, policy, inspectPrivateEdgeOnly)
}

type privateEdgeContainerAction int

const (
	inspectPrivateEdgeOnly privateEdgeContainerAction = iota
	ensurePrivateEdge
	ensureNeutralPrivateEdge
)

func checkPrivateEdgeContainer(
	ctx context.Context,
	policy PrivateEdgeContainerPolicy,
	action privateEdgeContainerAction,
) (PrivateEdgeContainerSnapshot, error) {
	var empty PrivateEdgeContainerSnapshot
	path, err := PrivateEdgeHostStateRoot(policy.HostID)
	if err != nil || !imageref.IsDigestPinned(policy.Image) || !validRuntimeID(policy.BridgeID) ||
		!validPrivateEdgeContainerBinding(policy.Binding) {
		return empty, errs.New(errs.KindValidationFailed, "private edge requires a pinned image and exact Host binding")
	}
	if _, err := privateEdgeStateStat(privateEdgeHostRoot); err != nil {
		return empty, err
	}
	directory, err := (&Store{stateRoot: path}).open(ctx)
	if err != nil {
		return empty, err
	}
	defer directory.close()
	if action == ensureNeutralPrivateEdge {
		raw, _, err := directory.read(privateEdgeManifestFile, maximumStateBytes)
		if err != nil {
			return empty, err
		}
		neutral := isNeutralPrivateEdgeManifest(raw)
		clear(raw)
		if !neutral {
			action = inspectPrivateEdgeOnly
		}
	}
	caddyState := filepath.Join(localStateRoot, policy.HostID)
	identity, err := privateEdgeBindingIdentity(directory, caddyState, policy)
	if err != nil {
		return empty, err
	}
	if err := verifyLocalAddresses([]netip.AddrPort{
		policy.Binding.Listen, netip.AddrPortFrom(policy.Binding.Egress, policy.Binding.Listen.Port()),
	}); err != nil {
		return empty, err
	}
	engine, err := client.New(client.WithHost(hostDockerSocket))
	if err != nil {
		return empty, errs.Wrap(errs.KindInternal, err)
	}
	defer engine.Close()
	if err := verifyPrivateEdgeBridge(ctx, engine, policy); err != nil {
		return empty, err
	}
	image, err := engine.ImageInspect(ctx, policy.Image)
	if err != nil || !strings.HasPrefix(image.ID, "sha256:") ||
		!validRuntimeID(strings.TrimPrefix(image.ID, "sha256:")) || image.Config == nil ||
		len(image.Config.Volumes) != 0 || image.Config.Healthcheck != nil {
		return empty, conflict("private edge requires the exact installed image without implicit mounts or procedures")
	}
	env, err := privateOriginImageEnv(image.Config.Env)
	if err != nil {
		return empty, err
	}
	wanted := privateEdgeContainerOptions(policy.HostID, image.ID, path, caddyState, identity, env)
	if action != inspectPrivateEdgeOnly {
		return ensurePrivateEdgeContainer(ctx, engine, wanted, func() error {
			return verifyPortsAvailable(ctx, engine, []netip.AddrPort{policy.Binding.Listen})
		})
	}
	return inspectRunningPrivateEdge(ctx, engine, wanted, "")
}

func validPrivateEdgeContainerBinding(binding PrivateEdgeBinding) bool {
	return validPrivateOrigin(binding.Listen) && binding.Listen.Port() == ingressexecution.PrivateRelayPort &&
		privateRelayIPv4(binding.CaddyPeer) && privateRelayIPv4(binding.Egress) &&
		binding.Listen.Addr() != binding.CaddyPeer && binding.Listen.Addr() != binding.Egress &&
		binding.CaddyPeer != binding.Egress
}

func privateEdgeStateStat(path string) (unix.Stat_t, error) {
	var stat unix.Stat_t
	if err := unix.Lstat(path, &stat); err != nil || stat.Uid != 0 ||
		stat.Mode&(unix.S_IFMT|0o777) != unix.S_IFDIR|0o700 {
		return unix.Stat_t{}, conflict("private edge state is not a private root-owned directory")
	}
	return stat, nil
}

func privateEdgeBindingIdentity(directory *stateDirectory, caddyState string, policy PrivateEdgeContainerPolicy,
) (string, error) {
	var edge unix.Stat_t
	if err := unix.Fstat(int(directory.file.Fd()), &edge); err != nil || edge.Uid != 0 {
		return "", conflict("private edge activation directory is not owned by root")
	}
	caddy, err := privateEdgeStateStat(caddyState)
	if err != nil {
		return "", err
	}
	raw, found, err := directory.read("binding.json", 4096)
	if err != nil || !found {
		return "", conflict("private edge staged binding is unavailable")
	}
	binding, err := jcs.Decode[PrivateEdgeBinding](raw)
	if err != nil || binding != policy.Binding {
		return "", conflict("private edge staged binding differs from its approved Host policy")
	}
	certificate, trust, err := loadRelayCredentials(directory, "edge.pem", "edge-key.pem", "origin-roots.pem")
	if err != nil {
		return "", err
	}
	if _, err := privateRelayCertificate(certificate, x509.ExtKeyUsageClientAuth); err != nil {
		return "", err
	}
	journal := &privateEdgeJournal{directory: directory, egress: binding.Egress, certificate: certificate, trust: trust}
	if journal.snapshot() == nil {
		return "", conflict("private edge has no valid initial publication manifest")
	}
	digest := sha256.New()
	fmt.Fprintf(digest, "groundplane-private-edge/v1\n%s\n%d\n%d\n%d\n%d\n",
		policy.BridgeID, edge.Dev, edge.Ino, caddy.Dev, caddy.Ino)
	bindSum := sha256.Sum256(raw)
	digest.Write(bindSum[:])
	for _, name := range []string{"edge.pem", "origin-roots.pem"} {
		raw, present, err := directory.read(name, 64<<10)
		if err != nil || !present {
			return "", conflict("private edge public binding changed during inspection")
		}
		sum := sha256.Sum256(raw)
		digest.Write(sum[:])
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func verifyPrivateEdgeBridge(ctx context.Context, engine *client.Client, policy PrivateEdgeContainerPolicy) error {
	bridge, err := inspectBridge(ctx, engine, policy.HostID, policy.BridgeID)
	if err != nil {
		return err
	}
	binding := policy.Binding
	for _, subnet := range bridge.IPAM.Config {
		if subnet.Gateway == binding.Listen.Addr() && subnet.Subnet.Contains(binding.CaddyPeer) &&
			binding.CaddyPeer != subnet.Subnet.Addr() && subnet.Subnet.Contains(binding.CaddyPeer.Next()) {
			caddy, err := engine.ContainerInspect(ctx, edgeName(policy.HostID), client.ContainerInspectOptions{})
			if errdefs.IsNotFound(err) && len(bridge.Containers) == 0 {
				return nil // The owned bridge is empty before first Caddy activation.
			}
			if err != nil {
				return provisionError(ctx, "inspect the private edge Caddy peer", err)
			}
			runtime := caddy.Container
			if runtime.Config == nil || runtime.HostConfig == nil || runtime.State == nil ||
				runtime.Config.Labels[hostLabel] != policy.HostID || runtime.Config.Labels[roleLabel] != RuntimeRole ||
				runtime.HostConfig.NetworkMode != container.NetworkMode(policy.BridgeID) {
				return conflict("private edge Caddy peer differs from the approved Host")
			}
			for id, member := range bridge.Containers {
				if id != runtime.ID || member.IPv4Address.Addr() != binding.CaddyPeer {
					return conflict("private edge bridge contains an unapproved peer")
				}
			}
			if runtime.State.Running && len(bridge.Containers) != 1 {
				return conflict("the running Caddy peer is missing from the approved private edge bridge")
			}
			return nil
		}
	}
	return conflict("private edge listener and Caddy peer are outside the owned bridge")
}

func privateEdgeContainerOptions(hostID, imageID, path, caddyState, bindingID string, env []string,
) client.ContainerCreateOptions {
	options := privateOriginContainerOptions(hostID, imageID, path, bindingID, env)
	options.Name = "gp-private-edge-" + strings.ToLower(hostID)
	options.Config.Cmd = []string{PrivateEdgeArgument}
	options.Config.Labels = map[string]string{
		roleLabel:        privateEdgeRole,
		hostLabel:        hostID,
		privateEdgeOwner: bindingID,
	}
	options.HostConfig.Mounts[0].Target = PrivateEdgeStateRoot
	options.HostConfig.Mounts = append(options.HostConfig.Mounts,
		mount.Mount{
			Type: mount.TypeBind, Source: caddyState, Target: RelayStateRoot, ReadOnly: true,
			BindOptions: &mount.BindOptions{NonRecursive: true, Propagation: mount.PropagationRPrivate},
		},
		mount.Mount{
			Type: mount.TypeTmpfs, Target: PrivateEdgeProbeDirectory,
			TmpfsOptions: &mount.TmpfsOptions{SizeBytes: 1 << 20, Mode: 0o700},
		},
	)
	return options
}

func inspectPrivateEdge(ctx context.Context, engine privateOriginEngine, wanted client.ContainerCreateOptions,
) (container.InspectResponse, error) {
	result, err := engine.ContainerInspect(ctx, wanted.Name, client.ContainerInspectOptions{})
	if errdefs.IsNotFound(err) {
		return container.InspectResponse{}, nil
	}
	if err != nil {
		return container.InspectResponse{}, provisionError(ctx, "inspect the private edge", err)
	}
	if !matchingPrivateEdge(result.Container, wanted) {
		return container.InspectResponse{}, conflict("private edge has drifted from its captured installation")
	}
	return result.Container, nil
}

func ensurePrivateEdgeContainer(ctx context.Context, engine privateOriginEngine, wanted client.ContainerCreateOptions,
	checkPorts func() error,
) (PrivateEdgeContainerSnapshot, error) {
	var empty PrivateEdgeContainerSnapshot
	observed, err := inspectPrivateEdge(ctx, engine, wanted)
	if err != nil {
		return empty, err
	}
	if observed.ID != "" && observed.State.Running {
		return privateEdgeRunningSnapshot(observed)
	}
	if err := checkPorts(); err != nil {
		return empty, err
	}
	if observed.ID == "" {
		result, err := engine.ContainerCreate(ctx, wanted)
		if err != nil {
			return empty, provisionError(ctx, "create the private edge", err)
		}
		observed, err = inspectPrivateEdge(ctx, engine, wanted)
		if err != nil || observed.ID == "" || observed.ID != result.ID {
			return empty, conflict("created private edge does not have captured ownership")
		}
	}
	if _, err := engine.ContainerStart(ctx, observed.ID, client.ContainerStartOptions{}); err != nil {
		return empty, provisionError(ctx, "start the private edge", err)
	}
	return inspectRunningPrivateEdge(ctx, engine, wanted, observed.ID)
}

func inspectRunningPrivateEdge(ctx context.Context, engine privateOriginEngine, wanted client.ContainerCreateOptions,
	expectedID string,
) (PrivateEdgeContainerSnapshot, error) {
	observed, err := inspectPrivateEdge(ctx, engine, wanted)
	if err != nil {
		return PrivateEdgeContainerSnapshot{}, err
	}
	if expectedID != "" && observed.ID != expectedID {
		return PrivateEdgeContainerSnapshot{}, conflict("the captured private edge container identity changed")
	}
	return privateEdgeRunningSnapshot(observed)
}

func privateEdgeRunningSnapshot(observed container.InspectResponse) (PrivateEdgeContainerSnapshot, error) {
	if observed.ID == "" || !observed.State.Running || observed.State.Pid <= 0 {
		return PrivateEdgeContainerSnapshot{}, conflict("the captured private edge is not running")
	}
	started, err := time.Parse(time.RFC3339Nano, observed.State.StartedAt)
	if err != nil || started.IsZero() {
		return PrivateEdgeContainerSnapshot{}, conflict("the captured private edge process identity is unavailable")
	}
	return PrivateEdgeContainerSnapshot{
		ID:        observed.ID,
		PID:       observed.State.Pid,
		StartedAt: observed.State.StartedAt,
	}, nil
}

func matchingPrivateEdge(observed container.InspectResponse, wanted client.ContainerCreateOptions) bool {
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
		config.Labels[roleLabel] != privateEdgeRole || config.Labels[hostLabel] != wanted.Config.Labels[hostLabel] ||
		config.Labels[privateEdgeOwner] != wanted.Config.Labels[privateEdgeOwner] ||
		config.OpenStdin || config.Tty || len(config.Volumes) != 0 || config.Healthcheck != nil {
		return false
	}
	return matchingPrivateOriginIsolation(host, wanted.HostConfig) && matchingPrivateEdgeMounts(observed, wanted)
}

func matchingPrivateEdgeMounts(observed container.InspectResponse, wanted client.ContainerCreateOptions) bool {
	configured, expected := observed.HostConfig.Mounts, wanted.HostConfig.Mounts
	if len(configured) != len(expected) || len(observed.Mounts) < 2 || len(observed.Mounts) > len(expected) {
		return false
	}
	for _, spec := range expected {
		index := slices.IndexFunc(configured, func(item mount.Mount) bool { return item.Target == spec.Target })
		if index < 0 || !matchingPrivateEdgeMount(configured[index], spec) {
			return false
		}
		index = slices.IndexFunc(
			observed.Mounts,
			func(item container.MountPoint) bool { return item.Destination == spec.Target },
		)
		if spec.Type == mount.TypeTmpfs {
			// Daemon inspect may list tmpfs only under HostConfig.Mounts.
			if index >= 0 && (observed.Mounts[index].Type != mount.TypeTmpfs || observed.Mounts[index].Source != "") {
				return false
			}
			continue
		}
		if index < 0 || observed.Mounts[index].Type != mount.TypeBind || observed.Mounts[index].Source != spec.Source ||
			observed.Mounts[index].Propagation != mount.PropagationRPrivate || observed.Mounts[index].RW {
			return false
		}
	}
	return len(observed.Mounts) == 2 || slices.ContainsFunc(observed.Mounts, func(item container.MountPoint) bool {
		return item.Destination == PrivateEdgeProbeDirectory
	})
}

func matchingPrivateEdgeMount(actual, expected mount.Mount) bool {
	if actual.Type != expected.Type || actual.Source != expected.Source || actual.Target != expected.Target ||
		actual.ReadOnly != expected.ReadOnly {
		return false
	}
	if expected.Type == mount.TypeBind {
		return actual.BindOptions != nil && *actual.BindOptions == *expected.BindOptions
	}
	return actual.TmpfsOptions != nil && actual.TmpfsOptions.Mode == expected.TmpfsOptions.Mode &&
		actual.TmpfsOptions.SizeBytes == expected.TmpfsOptions.SizeBytes && len(actual.TmpfsOptions.Options) == 0
}
