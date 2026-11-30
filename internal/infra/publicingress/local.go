package publicingress

import (
	"context"
	"net/netip"
	"os"
	"path/filepath"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
	"golang.org/x/sys/unix"
)

// AgentCompanionBase and the activation directory live in the managed Agent's
// existing host state mount. Neither is part of the primary config document.
const AgentCompanionBase = "/var/lib/groundplane/agent/agent.yaml"
const localStateRoot = "/var/lib/groundplane/agent/public-ingress"

type Local struct {
	config config.PublicIngressConfig
	runner runner.Runner
}

func NewLocal(cfg config.PublicIngressConfig, taskRunner runner.Runner) (*Local, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if taskRunner == nil {
		return nil, errs.New(
			errs.KindInternal,
			"public ingress requires a bounded local command runner",
		)
	}
	return &Local{config: cfg, runner: taskRunner}, nil
}

func (local *Local) Apply(
	ctx context.Context,
	plan ingressexecution.Plan,
) (ingressexecution.Report, error) {
	options, err := local.plan(ctx, plan)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	if plan.Withdraw {
		return local.withdraw(ctx, plan, options)
	}
	if err := verifyLocalAddresses(options.Listeners); err != nil {
		return uncertainCheck(ingressexecution.FailureListener, err)
	}
	origins, err := routeOrigins(plan.Configuration)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	private, err := privateEdgeRoutesForPlan(plan, origins)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	engine, err := client.New(client.WithHost(hostDockerSocket))
	if err != nil {
		return ingressexecution.Report{}, err
	}
	defer engine.Close()
	bridge, err := inspectBridge(ctx, engine, options.HostID, options.NetworkID)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	if err := local.verifyRelayBridge(ctx, engine, bridge); err != nil {
		return ingressexecution.Report{}, err
	}
	image, err := engine.ImageInspect(ctx, options.Image)
	if err != nil {
		return ingressexecution.Report{}, provisionError(ctx, "verify the pinned Caddy image", err)
	}
	if err := local.verifyEdgeMembership(
		ctx,
		engine,
		bridge,
		options.HostID,
		image.ID,
		options.Listeners,
	); err != nil {
		return ingressexecution.Report{}, err
	}
	if err := checkRelayOrigins(ctx, local.config.Relay.Listen(), origins); err != nil {
		return uncertainCheck(ingressexecution.FailureOrigin, err)
	}
	if plan.Predecessor != nil {
		return local.applyExisting(ctx, plan, options, private)
	}
	if err := prepareLocalState(options.StateDirectory); err != nil {
		return ingressexecution.Report{}, err
	}
	if err := local.ensureRelay(ctx, engine, options.StateDirectory); err != nil {
		return ingressexecution.Report{}, err
	}
	identity, err := Provision(ctx, options)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	return local.bootstrap(ctx, plan, identity)
}

func (local *Local) applyExisting(ctx context.Context, plan ingressexecution.Plan,
	options ProvisionOptions, private []routeOrigin,
) (ingressexecution.Report, error) {
	running := plan.Predecessor.Digest != ingressexecution.WithdrawalDigest
	identity, err := inspectInstallation(ctx, options, plan.Predecessor.RuntimeID, &running)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	engine, err := client.New(client.WithHost(hostDockerSocket))
	if err != nil {
		return ingressexecution.Report{}, err
	}
	defer engine.Close()
	if _, err := local.inspectRelay(ctx, engine, options.StateDirectory, true); err != nil {
		return ingressexecution.Report{}, err
	}
	if err := probeTCP(ctx, local.config.Relay.Listen()); err != nil {
		return uncertainCheck(ingressexecution.FailureOrigin, err)
	}
	check := activationCheck{revision: plan.Revision, digest: plan.Digest}
	store, err := local.store(identity, &check)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	config := Configuration{
		RuntimeID: identity.RuntimeID,
		Revision:  plan.Revision,
		JSON:      plan.Configuration,
	}
	var prepare func(context.Context) error
	if plan.PrivateEdge != nil {
		prepare = func(ctx context.Context) error {
			return local.stagePrivateEdge(ctx, plan, private)
		}
	}
	var receipt Receipt
	if running {
		receipt, err = store.apply(ctx, *plan.Predecessor, config, prepare)
	} else {
		receipt, err = store.Enable(ctx, *plan.Predecessor, config, prepare)
	}
	if err != nil {
		if !running {
			candidate, captureErr := Describe(config)
			if captureErr == nil {
				receipt, observationErr := store.ObserveEnable(ctx, *plan.Predecessor, candidate)
				if observationErr == nil {
					return local.verifiedReport(ctx, store, plan, receipt)
				}
			}
			return uncertainCheck(check.failure, err)
		}
		// A failed candidate can have restored the exact predecessor. Evidence
		// after the attempt, rather than a particular error string, settles it.
		if observed, observationErr := local.observeReport(
			ctx,
			store,
			plan,
			*plan.Predecessor,
		); observationErr == nil {
			if observed.Result == ingressexecution.Restored {
				observed.FailureStage = check.failure
			}
			return observed, nil
		}
		return uncertainCheck(check.failure, err)
	}
	report, err := local.verifiedReport(ctx, store, plan, receipt)
	if err != nil {
		return uncertainCheck(check.failure, err)
	}
	return report, nil
}

func (local *Local) withdraw(
	ctx context.Context, plan ingressexecution.Plan, options ProvisionOptions,
) (ingressexecution.Report, error) {
	running := true
	identity, err := inspectInstallation(ctx, options, plan.Predecessor.RuntimeID, &running)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	store, err := local.store(identity, nil)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	predecessor := Receipt(*plan.Predecessor)
	candidate := Receipt{RuntimeID: identity.RuntimeID, Revision: plan.Revision, Digest: plan.Digest}
	receipt, err := store.Withdraw(ctx, predecessor, plan.Revision)
	if err != nil {
		var observationErr error
		receipt, observationErr = store.ObserveWithdrawal(ctx, predecessor, candidate)
		if observationErr != nil {
			return uncertainCheck(ingressexecution.FailureListener, err)
		}
	}
	return localReport(plan, receipt)
}

func (local *Local) Observe(
	ctx context.Context,
	plan ingressexecution.Plan,
) (ingressexecution.Report, error) {
	return local.readOrRecover(ctx, plan, false)
}

func (local *Local) Recover(
	ctx context.Context,
	plan ingressexecution.Plan,
) (ingressexecution.Report, error) {
	return local.readOrRecover(ctx, plan, true)
}

func (local *Local) readOrRecover(ctx context.Context, plan ingressexecution.Plan, recover bool,
) (ingressexecution.Report, error) {
	options, err := local.plan(ctx, plan)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	expectedID := ""
	if plan.Predecessor != nil {
		expectedID = plan.Predecessor.RuntimeID
	}
	var expectedRunning *bool
	if !plan.Withdraw && plan.Predecessor != nil && plan.Predecessor.Digest != ingressexecution.WithdrawalDigest {
		running := true
		expectedRunning = &running
	}
	identity, err := inspectInstallation(ctx, options, expectedID, expectedRunning)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	if plan.Predecessor == nil {
		return local.bootstrap(ctx, plan, identity)
	}
	store, err := local.store(identity, nil)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	predecessor := Receipt(*plan.Predecessor)
	candidate := Receipt{
		RuntimeID: identity.RuntimeID,
		Revision:  plan.Revision,
		Digest:    plan.Digest,
	}
	if plan.Withdraw {
		var receipt Receipt
		if recover {
			receipt, err = store.RecoverWithdrawal(ctx, predecessor, candidate)
		} else {
			receipt, err = store.ObserveWithdrawal(ctx, predecessor, candidate)
		}
		if err != nil {
			return ingressexecution.Report{}, err
		}
		return localReport(plan, receipt)
	}
	if predecessor.Digest == ingressexecution.WithdrawalDigest {
		var receipt Receipt
		if recover {
			receipt, err = store.RecoverEnable(ctx, predecessor, candidate)
		} else {
			receipt, err = store.ObserveEnable(ctx, predecessor, candidate)
		}
		if err != nil {
			return ingressexecution.Report{}, err
		}
		return local.verifiedReport(ctx, store, plan, receipt)
	}
	if recover {
		receipt, err := store.Recover(ctx, predecessor, candidate)
		if err == nil {
			return local.verifiedReport(ctx, store, plan, receipt)
		}
		// Recover may restore the previous known-good configuration and report
		// the candidate's failure. Only a matching live receipt proves restore.
		if observed, observationErr := local.observeReport(
			ctx,
			store,
			plan,
			predecessor,
		); observationErr == nil {
			return observed, nil
		}
		return ingressexecution.Report{}, err
	}
	return local.observeReport(ctx, store, plan, predecessor, candidate)
}

func (local *Local) bootstrap(
	ctx context.Context,
	plan ingressexecution.Plan,
	identity DockerIdentity,
) (ingressexecution.Report, error) {
	check := activationCheck{revision: plan.Revision, digest: plan.Digest}
	store, err := local.store(identity, &check)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	receipt, err := store.Bootstrap(ctx, Configuration{
		RuntimeID: identity.RuntimeID, Revision: plan.Revision, JSON: plan.Configuration,
	})
	if err != nil {
		return uncertainCheck(check.failure, err)
	}
	return localReport(plan, receipt)
}

func (local *Local) plan(
	ctx context.Context,
	plan ingressexecution.Plan,
) (ProvisionOptions, error) {
	if ctx == nil {
		return ProvisionOptions{}, conflict("public ingress requires an Agent context")
	}
	if err := ctx.Err(); err != nil {
		return ProvisionOptions{}, err
	}
	if err := plan.Validate(); err != nil {
		return ProvisionOptions{}, err
	}
	if plan.HostID != local.config.HostID {
		return ProvisionOptions{}, conflict("public ingress assignment belongs to a different Host")
	}
	if !plan.Withdraw {
		if _, err := caddyConfiguration(plan.Configuration); err != nil {
			return ProvisionOptions{}, err
		}
	}
	return ProvisionOptions{
		StateDirectory: filepath.Join(localStateRoot, plan.HostID),
		Image:          local.config.Image,
		NetworkID:      local.config.Bridge,
		HostID:         plan.HostID,
		Listeners:      localListeners(plan.Addresses),
		InitialJSON:    plan.Configuration,
		EdgeAddress:    local.config.Relay.EdgeIP,
	}, nil
}

func localListeners(addresses []netip.Addr) []netip.AddrPort {
	listeners := make([]netip.AddrPort, 0, 2*len(addresses))
	for _, address := range addresses {
		listeners = append(
			listeners,
			netip.AddrPortFrom(address, 80),
			netip.AddrPortFrom(address, 443),
		)
	}
	return listeners
}

func localReport(plan ingressexecution.Plan, receipt Receipt) (ingressexecution.Report, error) {
	identity := ingressexecution.Receipt(receipt)
	if !identity.Valid() {
		return ingressexecution.Report{}, conflict(
			"public ingress runtime returned invalid evidence",
		)
	}
	if receipt.Revision == plan.Revision && receipt.Digest == plan.Digest &&
		(plan.Predecessor == nil || receipt.RuntimeID == plan.Predecessor.RuntimeID) {
		return ingressexecution.Report{Result: ingressexecution.Applied, Receipt: &identity}, nil
	}
	if plan.Predecessor != nil && identity == *plan.Predecessor {
		return ingressexecution.Report{Result: ingressexecution.Restored, Receipt: &identity}, nil
	}
	return ingressexecution.Report{}, conflict("public ingress runtime returned unrelated evidence")
}

func inspectInstallation(
	ctx context.Context,
	options ProvisionOptions,
	expectedID string,
	expectedRunning *bool,
) (DockerIdentity, error) {
	engine, err := client.New(client.WithHost(hostDockerSocket))
	if err != nil {
		return DockerIdentity{}, err
	}
	defer engine.Close()
	image, err := engine.ImageInspect(ctx, options.Image)
	if err != nil {
		return DockerIdentity{}, provisionError(ctx, "verify Caddy image", err)
	}
	name := edgeName(options.HostID)
	actual, err := engine.ContainerInspect(ctx, name, client.ContainerInspectOptions{})
	if err != nil {
		return DockerIdentity{}, provisionError(ctx, "observe the owned edge", err)
	}
	identity := DockerIdentity{
		RuntimeID:      actual.Container.ID,
		ImageID:        image.ID,
		HostID:         options.HostID,
		NetworkID:      options.NetworkID,
		StateDirectory: options.StateDirectory,
		CertVolume:     name + "-tls",
		Listeners:      options.Listeners,
		EdgeAddress:    options.EdgeAddress,
	}
	if !validDockerIdentity(identity) || expectedID != "" && expectedID != identity.RuntimeID ||
		!matchesInstallation(actual.Container, edgeContainerOptions(name, identity), identity) ||
		expectedRunning != nil && actual.Container.State.Running != *expectedRunning {
		return DockerIdentity{}, conflict(
			"public ingress runtime differs from its captured installation",
		)
	}
	return identity, nil
}

func prepareLocalState(path string) error {
	if filepath.Dir(path) != localStateRoot {
		return conflict("public ingress state path is outside its managed root")
	}
	for _, directory := range []string{localStateRoot, path} {
		if err := os.Mkdir(directory, 0o700); err != nil && !os.IsExist(err) {
			return errs.Wrap(errs.KindInternal, err)
		}
		var stat unix.Stat_t
		if err := unix.Lstat(directory, &stat); err != nil ||
			stat.Uid != 0 || stat.Mode&(unix.S_IFMT|0o777) != unix.S_IFDIR|0o700 {
			return conflict("public ingress state directory is not root-owned and private")
		}
	}
	return nil
}
