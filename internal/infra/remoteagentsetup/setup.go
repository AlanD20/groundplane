package remoteagentsetup

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/controllerendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"
)

const (
	runtimePort      = "8443"
	registrationPort = "8444"
)

type nativeController interface {
	VerifyBootstrap(context.Context) error
	LaunchRemoteAgentSetup(context.Context, string) error
	Stop(context.Context) error
	Start(context.Context) error
}

type Setup struct {
	Path             string
	Config           config.ControllerConfig
	Bootstrap        *config.RemoteAgentBootstrapConfig
	Native           nativeController
	BeforeRestart    func(context.Context, func() error) error
	ResolveRelease   func(context.Context, string) (string, error)
	InstalledRelease func(context.Context) (image, release string, installedDefault bool, err error)
}

type Request struct {
	ListenAddress string
	ServerName    string
	AgentImage    string
	AgentRelease  string
}

type Status struct {
	State         string `json:"state"`
	ListenAddress string `json:"listen_address,omitempty"`
	ServerName    string `json:"server_name,omitempty"`
	AgentImage    string `json:"agent_image,omitempty"`
	AgentRelease  string `json:"agent_release,omitempty"`
	Detail        string `json:"detail,omitempty"`
}

type receipt struct {
	Request      Request
	DefaultAgent bool
	Key          [32]byte
	ID           string
	Boot         string
	Deadline     time.Time
}

func (s Setup) directory() string { return config.RemoteAgentSetupDirectory(s.Path) }
func (s Setup) pending() string   { return s.directory() + ".pending" }

func (s Setup) Status(ctx context.Context) (Status, error) {
	current, err := s.status(ctx)
	if err != nil || (current.State != "unconfigured" && current.State != "failed") {
		return current, err
	}
	current.AgentImage, current.AgentRelease, err = s.defaultAgent(ctx)
	return current, err
}

func (s Setup) status(ctx context.Context) (Status, error) {
	if err := ctx.Err(); err != nil {
		return Status{}, err
	}
	if s.Bootstrap != nil && s.Config.RemoteAgent != nil {
		if _, err := os.Stat(filepath.Join(s.directory(), "confirmed")); err == nil ||
			s.Bootstrap.PrivateKey != filepath.Join(s.directory(), "registration-key.pem") {
			address, _ := s.Bootstrap.ListenAddress()
			release := ""
			if item, found, err := readReceipt(s.directory()); err != nil {
				return Status{}, err
			} else if found && item.Request.AgentImage == s.Bootstrap.AgentImage {
				release = item.Request.AgentRelease
			}
			return status("ready", Request{
				ListenAddress: address.Addr().String(), ServerName: s.Bootstrap.ControllerServerName,
				AgentImage: s.Bootstrap.AgentImage, AgentRelease: release,
			}), nil
		}
	}
	for _, path := range []string{s.pending(), s.directory()} {
		item, found, err := readReceipt(path)
		if err != nil {
			return Status{}, err
		}
		if found {
			if item.active() {
				return status("applying", item.Request), nil
			}
			result := status("failed", item.Request)
			result.Detail = "Setup did not finish. Check the Controller journal, then retry."
			return result, nil
		}
	}
	if item, found, err := readReceipt(s.directory() + ".failed"); err != nil {
		return Status{}, err
	} else if found {
		if _, err := os.Stat(filepath.Join(s.directory()+".failed", "recovered")); errors.Is(err, fs.ErrNotExist) && item.active() {
			return status("applying", item.Request), nil
		}
		result := status("failed", item.Request)
		result.Detail = "Remote registration could not be enabled. Check the Controller journal, then retry."
		return result, nil
	}
	return Status{
		State:         "unconfigured",
		ListenAddress: s.suggestAddress(),
	}, nil
}

func (s Setup) Enable(
	ctx context.Context,
	request Request,
	key string,
) (Status, error) {
	if s.Native == nil {
		return Status{}, errs.New(
			errs.KindRequestUnavailable,
			"Setup requires the native Controller installation",
		)
	}
	if request.AgentRelease != "" && request.AgentImage != "" {
		return Status{}, errs.New(errs.KindValidationFailed, "Choose an Agent release or a custom image")
	}
	if request.ServerName == "" {
		request.ServerName = request.ListenAddress
	}
	keyHash := sha256.Sum256([]byte(key))
	current, err := s.status(ctx)
	if err != nil {
		return current, err
	}
	if current.State == "applying" {
		return s.replay(request, keyHash)
	}
	unlock, err := s.lock()
	if err != nil {
		return current, err
	}
	defer unlock()
	if current, err = s.status(ctx); err != nil {
		return current, err
	}
	switch current.State {
	case "applying":
		return s.replay(request, keyHash)
	case "ready":
		if item, found, err := readReceipt(s.directory()); err != nil {
			return current, err
		} else if found && item.Key == keyHash && item.matchesRequest(request) {
			return current, nil
		}
		return current, errs.New(errs.KindStateConflict, "Remote Agent registration is already enabled")
	}
	if err := s.rejectManualConfiguration(); err != nil {
		return current, err
	}
	if err := s.Native.VerifyBootstrap(ctx); err != nil {
		return current, err
	}
	defaultAgent := request.AgentRelease == "" && request.AgentImage == ""
	if defaultAgent {
		request.AgentImage, request.AgentRelease, err = s.defaultAgent(ctx)
		if err != nil {
			return current, err
		}
	} else if request.AgentRelease != "" {
		if s.ResolveRelease == nil {
			return current, errs.New(errs.KindRequestUnavailable, "Published Agent release resolution is unavailable")
		}
		resolveContext, cancel := context.WithTimeout(ctx, 15*time.Second)
		image, err := s.ResolveRelease(resolveContext, request.AgentRelease)
		cancel()
		if err != nil {
			return current, err
		}
		request.AgentImage = image
	}
	if err := validateRequest(ctx, request); err != nil {
		return current, err
	}
	boot, err := readBoot()
	if err != nil {
		return current, err
	}
	item := receipt{
		Request:      request,
		DefaultAgent: defaultAgent,
		Key:          keyHash,
		ID:           ids.New(ids.KindTask),
		Boot:         boot,
		Deadline:     time.Now().Add(4 * time.Minute),
	}
	if err := s.BeforeRestart(ctx, func() error { return s.stage(ctx, item) }); err != nil {
		return current, err
	}
	if err := s.Native.LaunchRemoteAgentSetup(context.WithoutCancel(ctx), item.ID); err != nil {
		// The worker cannot enter the reservation while this process holds
		// the setup lock. Withdraw only this unused bundle.
		if markErr := writeSynced(filepath.Join(s.pending(), "recovered"), nil); markErr != nil {
			return current, errors.Join(err, markErr)
		}
		return current, errors.Join(err, s.markFailed(s.pending()))
	}
	return status("applying", request), nil
}

func (s Setup) replay(request Request, key [32]byte) (Status, error) {
	for _, path := range []string{s.pending(), s.directory()} {
		item, found, err := readReceipt(path)
		if err != nil {
			return Status{}, err
		}
		if found && item.active() && item.Key == key && item.matchesRequest(request) {
			return status("applying", item.Request), nil
		}
	}
	return Status{}, errs.New(errs.KindStateConflict, "Remote Agent setup is already in progress")
}

// Compare the original selector. A default or explicit tag is resolved only
// at admission, and its captured image stays fixed across retries.
func (item receipt) matchesRequest(requested Request) bool {
	persisted := item.Request
	if item.DefaultAgent {
		persisted.AgentImage, persisted.AgentRelease = "", ""
		return persisted == requested
	}
	if persisted.AgentRelease != "" && requested.AgentRelease != "" {
		persisted.AgentImage = ""
	}
	return persisted == requested
}

func (s Setup) rejectManualConfiguration() error {
	for _, suffix := range []string{".remote-agent.yaml", ".remote-agent-bootstrap.yaml"} {
		if _, err := os.Lstat(s.Path + suffix); !errors.Is(err, fs.ErrNotExist) {
			return errs.New(errs.KindStateConflict, "The Controller has manually configured Remote Agent listeners")
		}
	}
	return nil
}

func (s Setup) defaultAgent(ctx context.Context) (string, string, error) {
	if s.InstalledRelease != nil {
		image, release, installedDefault, err := s.InstalledRelease(ctx)
		if err != nil || installedDefault {
			return image, release, err
		}
	}
	return suggestedImage(s.Config.Agent.Image), "", nil
}

func suggestedImage(image string) string {
	if imageref.IsDigestPinned(image) && !strings.HasPrefix(image, "registry.groundplane.internal:") {
		return image
	}
	return ""
}

func privateSetupAddress(ip netip.Addr) bool {
	return ip.Is4() && (ip.IsPrivate() || controllerendpoint.IsTailnet(ip))
}

func (s Setup) suggestAddress() string {
	for _, raw := range s.Config.HTTPAddresses() {
		if address, err := netip.ParseAddrPort(raw); err == nil && privateSetupAddress(address.Addr()) {
			return address.Addr().String()
		}
	}
	return ""
}

func validateRequest(ctx context.Context, request Request) error {
	ip, err := netip.ParseAddr(request.ListenAddress)
	if err != nil || !privateSetupAddress(ip) {
		return errs.New(errs.KindValidationFailed, "Enter a private IPv4 address assigned to the Controller host")
	}
	if !imageref.IsDigestPinned(request.AgentImage) {
		return errs.New(
			errs.KindValidationFailed,
			"Enter a digest-pinned Agent image that the destination hosts can pull",
		)
	}
	assigned := false
	addresses, err := net.InterfaceAddrs()
	if err != nil {
		return err
	}
	for _, local := range addresses {
		if prefix, err := netip.ParsePrefix(local.String()); err == nil && prefix.Addr().Unmap() == ip {
			assigned = true
			break
		}
	}
	if !assigned {
		return errs.New(errs.KindValidationFailed, "The selected address is not assigned to this Controller host")
	}
	for _, port := range []string{runtimePort, registrationPort} {
		address := net.JoinHostPort(request.ListenAddress, port)
		listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", address)
		if err != nil {
			return errs.New(
				errs.KindValidationFailed,
				"The Controller cannot bind "+address+". Check the host address and port availability",
			)
		}
		if err := listener.Close(); err != nil {
			return err
		}
	}
	if request.ServerName == request.ListenAddress {
		return nil
	}
	lookup, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resolved, err := net.DefaultResolver.LookupNetIP(lookup, "ip", request.ServerName)
	if err != nil || len(resolved) != 1 || resolved[0].Unmap() != ip {
		return errs.New(errs.KindValidationFailed, "The optional DNS name must resolve to the selected private address")
	}
	return nil
}

func (s Setup) stage(ctx context.Context, item receipt) error {
	dir, err := os.MkdirTemp(filepath.Dir(s.Path), ".remote-agent-setup-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err := provisionCertificates(dir, item.Request.ServerName); err != nil {
		return err
	}
	file := func(name string) string { return filepath.Join(s.directory(), name+".pem") }
	runtime := config.RemoteControllerTLSConfig{
		Listen:      net.JoinHostPort(item.Request.ListenAddress, runtimePort),
		Certificate: file("runtime"), PrivateKey: file("runtime-key"),
		EnrollmentCACertificate: file("enrollment-ca"), EnrollmentCAPrivateKey: file("enrollment-ca-key"),
	}
	bootstrap := config.RemoteAgentBootstrapConfig{
		Listen:      net.JoinHostPort(item.Request.ListenAddress, registrationPort),
		Origin:      "https://" + net.JoinHostPort(item.Request.ServerName, registrationPort),
		Certificate: file("registration"), PrivateKey: file("registration-key"),
		ControllerEndpoint:   net.JoinHostPort(item.Request.ServerName, runtimePort),
		ControllerServerName: item.Request.ServerName, ControllerCACertificate: file("runtime-ca"),
		AgentImage: item.Request.AgentImage,
	}
	for name, value := range map[string]any{"remote-agent": runtime, "remote-agent-bootstrap": bootstrap} {
		contents, err := yaml.Marshal(value)
		if err != nil {
			return err
		}
		if err := writeSynced(filepath.Join(dir, "controller.yaml."+name+".yaml"), contents); err != nil {
			return err
		}
	}
	candidate := s.Config
	candidate.RemoteAgent = &runtime
	if err := candidate.Validate(); err != nil {
		return errs.Wrap(errs.KindValidationFailed, err)
	}
	if _, err := config.LoadRemoteAgentBootstrap(ctx, filepath.Join(dir, "controller.yaml"), candidate); err != nil {
		return errs.Wrap(errs.KindValidationFailed, err)
	}
	data, err := json.Marshal(item)
	if err != nil {
		return err
	}
	if err := writeSynced(filepath.Join(dir, "receipt.json"), data); err != nil {
		return err
	}
	if err := syncDirectory(dir); err != nil {
		return err
	}
	for _, stale := range []string{s.pending(), s.directory()} {
		if old, found, err := readReceipt(stale); err != nil {
			return err
		} else if found {
			if old.active() {
				return errs.New(errs.KindStateConflict, "Remote Agent setup is already in progress")
			}
			if _, err := os.Lstat(filepath.Join(stale, "confirmed")); !errors.Is(err, fs.ErrNotExist) {
				return errs.New(errs.KindStateConflict, "The managed enrollment bundle is already configured")
			}
			if err := os.RemoveAll(stale); err != nil {
				return err
			}
		}
	}
	if err := renameNew(dir, s.pending()); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(s.Path))
}

func renameNew(from, to string) error {
	return unix.Renameat2(unix.AT_FDCWD, from, unix.AT_FDCWD, to, unix.RENAME_NOREPLACE)
}

func (s Setup) lock() (func(), error) {
	fd, err := unix.Open(s.directory()+".lock", unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = unix.Close(fd)
		return nil, errs.New(errs.KindStateConflict, "Remote Agent setup is already in progress")
	}
	return func() { _ = unix.Close(fd) }, nil
}

func readReceipt(path string) (receipt, bool, error) {
	var item receipt
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return item, false, nil
	}
	if err != nil {
		return item, false, err
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || info.Mode().Perm() != 0o700 || !ok || owner.Uid != uint32(os.Geteuid()) {
		return item, false, fmt.Errorf("unsafe Remote Agent setup directory")
	}
	raw, err := os.ReadFile(filepath.Join(path, "receipt.json"))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if _, statErr := os.Lstat(path); errors.Is(statErr, fs.ErrNotExist) {
				return item, false, nil
			}
		}
		return item, false, err
	}
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, false, err
	}
	if ids.Validate(ids.KindTask, item.ID) != nil || item.Boot == "" || item.Deadline.IsZero() {
		return item, false, fmt.Errorf("invalid Remote Agent setup receipt")
	}
	return item, true, nil
}

func readBoot() (string, error) {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(data)), err
}

func (item receipt) active() bool {
	boot, err := readBoot()
	return err == nil && item.Boot == boot && time.Now().Before(item.Deadline)
}

func status(state string, request Request) Status {
	return Status{State: state, ListenAddress: request.ListenAddress,
		ServerName: request.ServerName, AgentImage: request.AgentImage, AgentRelease: request.AgentRelease}
}
