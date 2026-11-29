package publicingress

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"net/netip"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/client"
	"golang.org/x/sys/unix"
)

const privateOriginOperationTimeout = 30 * time.Second

// PrivateOriginHost executes sealed publication work against local Host policy.
// It never obtains credentials, a filesystem path or an image from the plan.
type PrivateOriginHost struct {
	policy     PrivateOriginContainerPolicy
	stateRoot  string
	publicPeer PrivateOriginPublicPeer
}

// PrivateOriginPublicPeer is the locally verified, public part of Host policy.
// Expiry limits Agent admission and does not travel in readiness messages.
type PrivateOriginPublicPeer struct {
	Address   netip.AddrPort
	DNSName   string
	SPKI      [32]byte
	ExpiresAt time.Time
}

// OpenPrivateOriginHost loads the explicitly staged, host-owned policy before
// enabling native work. It does not use Docker or start an origin.
func OpenPrivateOriginHost(ctx context.Context, hostID, image, dnsName string) (*PrivateOriginHost, error) {
	root, err := PrivateOriginHostStateRoot(hostID)
	if err != nil {
		return nil, err
	}
	if !imageref.IsDigestPinned(image) || !dnsname.Valid(dnsName) {
		return nil, errs.New(errs.KindValidationFailed, "private origin requires a pinned image and exact DNS identity")
	}
	directory, err := openPrivateOriginHostState(ctx, root)
	if err != nil {
		return nil, err
	}
	defer directory.close()
	binding, leaf, err := privateOriginPolicyBinding(directory)
	if err != nil {
		return nil, err
	}
	peer, err := privateOriginPublicPeer(binding, leaf, dnsName)
	if err != nil {
		return nil, err
	}
	policy := PrivateOriginContainerPolicy{HostID: hostID, Image: image, Binding: binding}
	return &PrivateOriginHost{policy: policy, stateRoot: root, publicPeer: peer}, nil
}

func (host *PrivateOriginHost) PublicPeer() PrivateOriginPublicPeer { return host.publicPeer }

// Bootstrap explicitly starts the approved listener before the first native
// publication. It can resume its own neutral journal after interruption. A
// missing journal alongside an existing runtime always requires recovery.
func (host *PrivateOriginHost) Bootstrap(ctx context.Context) error {
	if host == nil || ctx == nil {
		return conflict("private origin bootstrap requires approved Host policy")
	}
	ctx, cancel := context.WithTimeout(ctx, privateOriginOperationTimeout)
	defer cancel()
	if err := verifyLocalAddresses([]netip.AddrPort{host.policy.Binding.Listen}); err != nil {
		return err
	}
	directory, err := host.open(ctx)
	if err != nil {
		return err
	}
	neutral, err := stagePrivateOriginBootstrap(ctx, directory, host.requireAbsentRuntime)
	directory.close()
	if err != nil {
		return err
	}
	if !neutral {
		_, err := host.running(ctx, "")
		return err
	}
	// Container Ensure reacquires the directory lock and rechecks neutrality.
	// If native publication advanced while unlocked, it can only inspect it.
	runtimeID, err := host.checkContainer(ctx, ensureNeutralOrigin)
	if err != nil {
		return err
	}
	_, err = host.running(ctx, runtimeID)
	return err
}

func stagePrivateOriginBootstrap(ctx context.Context, directory *stateDirectory,
	requireAbsent func(context.Context) error,
) (bool, error) {
	manifest, observed, err := readOriginManifest(directory)
	if err != nil || observed.Generation > 0 {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if isNeutralPrivateOrigin(manifest) {
		return true, directory.file.Sync()
	}
	if err := requireAbsent(ctx); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return true, directory.replace(privateOriginManifestFile, []byte(privateOriginNeutralManifest))
}

func privateOriginPublicPeer(binding PrivateOriginBinding, leaf *x509.Certificate, dnsName string,
) (PrivateOriginPublicPeer, error) {
	if !dnsname.Valid(dnsName) || leaf == nil || !slices.Contains(leaf.DNSNames, dnsName) {
		return PrivateOriginPublicPeer{}, conflict("private origin certificate lacks its configured exact DNS identity")
	}
	return PrivateOriginPublicPeer{
		Address: binding.Listen, DNSName: dnsName, SPKI: sha256.Sum256(leaf.RawSubjectPublicKeyInfo),
		ExpiresAt: leaf.NotAfter,
	}, nil
}

func (host *PrivateOriginHost) Apply(ctx context.Context,
	plan ingressexecution.PrivateOriginPlan,
) (ingressexecution.PrivateOriginReport, error) {
	if err := host.validate(ctx, plan); err != nil {
		return ingressexecution.PrivateOriginReport{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, privateOriginOperationTimeout)
	defer cancel()
	if err := verifyLocalAddresses([]netip.AddrPort{plan.OriginAddress}); err != nil {
		return ingressexecution.PrivateOriginReport{}, err
	}
	runtimeID := plan.PreviousRuntimeID
	if runtimeID != "" {
		if _, err := host.running(ctx, runtimeID); err != nil {
			return ingressexecution.PrivateOriginReport{}, err
		}
	}
	adopted, err := host.publish(ctx, plan)
	if err != nil {
		return ingressexecution.PrivateOriginReport{}, err
	}
	if adopted != "" {
		runtimeID = adopted
	}
	if runtimeID == "" {
		runtimeID, err = host.checkContainer(ctx, ensurePrivateOrigin)
		if err != nil {
			return ingressexecution.PrivateOriginReport{}, err
		}
	}
	report, err := host.observe(ctx, plan, runtimeID)
	if err != nil {
		return ingressexecution.PrivateOriginReport{}, err
	}
	if report.Result != ingressexecution.Applied {
		return ingressexecution.PrivateOriginReport{}, conflict(
			"published private origin could not be independently observed",
		)
	}
	return report, nil
}

// Observe never recreates, starts or reloads a runtime, even after an
// interrupted first publication.
func (host *PrivateOriginHost) Observe(ctx context.Context,
	plan ingressexecution.PrivateOriginPlan,
) (ingressexecution.PrivateOriginReport, error) {
	if err := host.validate(ctx, plan); err != nil {
		return ingressexecution.PrivateOriginReport{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, privateOriginOperationTimeout)
	defer cancel()
	return host.observe(ctx, plan, plan.PreviousRuntimeID)
}

func (host *PrivateOriginHost) validate(ctx context.Context, plan ingressexecution.PrivateOriginPlan) error {
	if ctx == nil || host == nil || host.policy.HostID != plan.HostID ||
		host.policy.Binding.Listen != plan.OriginAddress {
		return conflict("private origin work belongs to another Host or listener")
	}
	if host.publicPeer.DNSName != plan.OriginName || host.publicPeer.SPKI != plan.OriginSPKI {
		return conflict("private origin work differs from the configured public TLS identity")
	}
	return plan.Validate()
}

func (host *PrivateOriginHost) publish(ctx context.Context, plan ingressexecution.PrivateOriginPlan) (string, error) {
	directory, err := host.open(ctx)
	if err != nil {
		return "", err
	}
	defer directory.close()
	var adopted string
	err = publishOriginManifest(ctx, directory, plan, func(ctx context.Context, neutral bool) error {
		if !neutral {
			return host.requireAbsentRuntime(ctx)
		}
		var err error
		adopted, err = checkPrivateOriginContainerInState(
			ctx,
			directory,
			host.policy,
			host.stateRoot,
			inspectRunningOrigin,
		)
		return err
	})
	return adopted, err
}

func (host *PrivateOriginHost) observe(ctx context.Context, plan ingressexecution.PrivateOriginPlan,
	expectedRuntime string,
) (ingressexecution.PrivateOriginReport, error) {
	directory, err := host.open(ctx)
	if err != nil {
		return ingressexecution.PrivateOriginReport{}, err
	}
	defer directory.close()
	manifest, observed, err := readOriginManifest(directory)
	if err != nil {
		return ingressexecution.PrivateOriginReport{}, err
	}
	candidate, err := plan.Manifest.Observation()
	if err != nil {
		return ingressexecution.PrivateOriginReport{}, err
	}
	if observed != plan.Previous && observed != candidate {
		return ingressexecution.PrivateOriginReport{}, conflict(
			"private origin journal differs from both captured manifests",
		)
	}
	if observed.Generation == 0 {
		if isNeutralPrivateOrigin(manifest) {
			_, err = checkPrivateOriginContainerInState(
				ctx,
				directory,
				host.policy,
				host.stateRoot,
				inspectNeutralOrigin,
			)
		} else {
			err = host.requireAbsentRuntime(ctx)
		}
		if err != nil {
			return ingressexecution.PrivateOriginReport{}, err
		}
		return ingressexecution.PrivateOriginReport{Result: ingressexecution.Restored, Observation: &observed}, nil
	}
	runtimeID, err := checkPrivateOriginContainerInState(
		ctx,
		directory,
		host.policy,
		host.stateRoot,
		inspectRunningOrigin,
	)
	if err != nil {
		return ingressexecution.PrivateOriginReport{}, err
	}
	if expectedRuntime != "" && expectedRuntime != runtimeID {
		return ingressexecution.PrivateOriginReport{}, conflict(
			"private origin runtime differs from its sealed identity",
		)
	}
	result := ingressexecution.Applied
	if observed == plan.Previous {
		result = ingressexecution.Restored
	}
	return ingressexecution.PrivateOriginReport{Result: result, Observation: &observed, RuntimeID: runtimeID}, nil
}

func (host *PrivateOriginHost) running(ctx context.Context, expected string) (string, error) {
	actual, err := host.checkContainer(ctx, inspectRunningOrigin)
	if err != nil {
		return "", err
	}
	if !validRuntimeID(actual) || expected != "" && expected != actual {
		return "", conflict("private origin runtime differs from its sealed identity")
	}
	return actual, nil
}

func (host *PrivateOriginHost) checkContainer(ctx context.Context, mode privateOriginContainerMode) (string, error) {
	directory, err := host.open(ctx)
	if err != nil {
		return "", err
	}
	defer directory.close()
	return checkPrivateOriginContainerInState(ctx, directory, host.policy, host.stateRoot, mode)
}

func (host *PrivateOriginHost) open(ctx context.Context) (*stateDirectory, error) {
	directory, err := openPrivateOriginHostState(ctx, host.stateRoot)
	if err != nil {
		return nil, err
	}
	if err := checkOriginPublicPeer(directory, host.policy.Binding, host.publicPeer); err != nil {
		directory.close()
		return nil, err
	}
	return directory, nil
}

func openPrivateOriginHostState(ctx context.Context, root string) (*stateDirectory, error) {
	var parent unix.Stat_t
	if err := unix.Lstat(privateOriginHostRoot, &parent); err != nil || parent.Uid != 0 ||
		parent.Mode&(unix.S_IFMT|0o777) != unix.S_IFDIR|0o700 {
		return nil, conflict("private origin state parent is not a private root-owned directory")
	}
	directory, err := (&Store{stateRoot: root}).open(ctx)
	if err != nil {
		return nil, err
	}
	var stat unix.Stat_t
	if err := unix.Fstat(int(directory.file.Fd()), &stat); err != nil || stat.Uid != 0 {
		directory.close()
		return nil, conflict("private origin state directory is not owned by root")
	}
	for _, name := range []string{"binding.json", "origin.pem", "origin-key.pem", "edge-roots.pem"} {
		if err := unix.Fstatat(int(directory.file.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil ||
			stat.Uid != 0 || stat.Mode&(unix.S_IFMT|0o777) != unix.S_IFREG|0o600 {
			directory.close()
			return nil, conflict(
				"private origin policy and credentials require root-owned regular files with mode 0600",
			)
		}
	}
	return directory, nil
}

func checkOriginPublicPeer(directory *stateDirectory, expected PrivateOriginBinding,
	peer PrivateOriginPublicPeer,
) error {
	binding, leaf, err := privateOriginPolicyBinding(directory)
	if err != nil {
		return err
	}
	if binding != expected || binding.Listen != peer.Address {
		return conflict("private origin binding differs from its sealed peer")
	}
	if !slices.Contains(leaf.DNSNames, peer.DNSName) || sha256.Sum256(leaf.RawSubjectPublicKeyInfo) != peer.SPKI {
		return conflict("private origin certificate differs from its sealed peer")
	}
	return nil
}

func privateOriginPolicyBinding(directory *stateDirectory) (PrivateOriginBinding, *x509.Certificate, error) {
	binding, certificate, roots, err := loadPrivateOriginBinding(directory.root)
	if err != nil || !validPrivateOrigin(binding.Listen) ||
		binding.Listen.Port() != ingressexecution.PrivateRelayPort ||
		binding.Listen.Addr() == binding.EdgeAddress {
		return PrivateOriginBinding{}, nil, conflict("private origin Host binding is invalid")
	}
	peer := PrivateRelayPeer{Address: binding.EdgeAddress, DNSName: binding.EdgeDNSName, SPKIHash: binding.EdgeSPKI}
	tlsConfig, err := privateRelayTLS(certificate, roots, peer, true)
	if err != nil {
		return PrivateOriginBinding{}, nil, err
	}
	leaf := tlsConfig.Certificates[0].Leaf
	now := time.Now()
	if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return PrivateOriginBinding{}, nil, conflict("private origin certificate is not current")
	}
	return binding, leaf, nil
}

func (host *PrivateOriginHost) requireAbsentRuntime(ctx context.Context) error {
	engine, err := client.New(client.WithHost(hostDockerSocket))
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer engine.Close()
	name := privateOriginContainerOptions(host.policy.HostID, "", "", "", nil).Name
	_, err = engine.ContainerInspect(ctx, name, client.ContainerInspectOptions{})
	if errdefs.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return provisionError(ctx, "inspect the private origin", err)
	}
	return conflict("private origin runtime exists without its captured journal")
}

func publishOriginManifest(ctx context.Context, directory *stateDirectory, plan ingressexecution.PrivateOriginPlan,
	checkInitialRuntime func(context.Context, bool) error,
) error {
	prior, observed, err := readOriginManifest(directory)
	if err != nil {
		return err
	}
	candidate, err := plan.Manifest.Observation()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if observed == candidate {
		if err := directory.file.Sync(); err != nil {
			return errs.Wrap(errs.KindInternal, err)
		}
		return nil
	}
	if observed != plan.Previous {
		return conflict("private origin journal predecessor changed")
	}
	if len(plan.Manifest.Routes) != len(prior.Routes)+1 || slices.Contains(prior.Routes, plan.Added) ||
		!slices.Contains(plan.Manifest.Routes, plan.Added) {
		return conflict("private origin publication must introduce only its sealed route")
	}
	for _, route := range prior.Routes {
		if !slices.Contains(plan.Manifest.Routes, route) {
			return conflict("private origin publication cannot replace or withdraw an incumbent route")
		}
	}
	if observed.Generation == 0 {
		if err := checkInitialRuntime(ctx, isNeutralPrivateOrigin(prior)); err != nil {
			return err
		}
	}
	raw, err := plan.Manifest.CanonicalBytes()
	if err != nil {
		return err
	}
	defer clear(raw)
	if err := ctx.Err(); err != nil {
		return err
	}
	return directory.replace(privateOriginManifestFile, raw)
}

func readOriginManifest(directory *stateDirectory) (ingressexecution.PrivateOriginManifest,
	ingressexecution.PrivateEdgeObservation, error,
) {
	var empty ingressexecution.PrivateOriginManifest
	var absent ingressexecution.PrivateEdgeObservation
	raw, found, err := directory.read(privateOriginManifestFile, maximumStateBytes)
	if err != nil || !found {
		return empty, absent, err
	}
	defer clear(raw)
	if bytes.Equal(raw, []byte(privateOriginNeutralManifest)) {
		return ingressexecution.PrivateOriginManifest{Routes: []ingressexecution.PrivateOriginRoute{}}, absent, nil
	}
	manifest, err := jcs.Decode[ingressexecution.PrivateOriginManifest](raw)
	if err != nil {
		return empty, absent, conflict("private origin journal is invalid")
	}
	observed, err := manifest.Observation()
	if err != nil {
		return empty, absent, err
	}
	return manifest, observed, nil
}

// readOriginManifest returns a non-nil empty Route slice only for the exact
// neutral sentinel. A missing journal has the legacy zero value with nil Routes.
func isNeutralPrivateOrigin(manifest ingressexecution.PrivateOriginManifest) bool {
	return manifest.Generation == 0 && manifest.Routes != nil
}
