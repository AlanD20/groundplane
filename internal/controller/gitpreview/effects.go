package gitpreview

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/netip"
	"regexp"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// Profile is the immutable, non-secret preset and public hostname selected for
// one preview generation. Native adapters resolve the preset without accepting
// repository-authored infrastructure or reusable production Secret references.
type Profile struct {
	PresetID string `json:"preset_id"`
	Hostname string `json:"hostname"`
	CIDRPool string `json:"cidr_pool"`
}

var digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

func (profile Profile) valid() bool {
	pool, err := netip.ParsePrefix(profile.CIDRPool)
	return digestPattern.MatchString(profile.PresetID) && dnsname.Valid(profile.Hostname) &&
		err == nil && pool.Addr().Is4() && pool.Masked().String() == profile.CIDRPool
}

type CapturedPolicy struct {
	ConnectionGeneration uint64
	PolicyRevision       int64
	PresetID             string
	PreviewDomain        string
	CIDRPool             string
	// Revoked is positive proof that the current generation ceased to be
	// eligible. An unavailable or ambiguous lookup must return an error instead.
	Revoked    bool
	Conditions []keyvalue.Condition
}

type PolicyAuthority interface {
	CaptureOpen(context.Context, State) (CapturedPolicy, error)
}

// GenerationOperation authorizes an exact stage and its stable replay key.
// An adapter must compare Conditions in the transaction accepting the effect,
// and return durable scoped receipts for prior accepted work or unknown results.
type GenerationOperation struct {
	Identity       Identity
	Generation     uint64
	Profile        Profile
	PolicyRevision int64
	// LifecycleKey binds generation-owned effect records across head revisions.
	LifecycleKey   string
	IdempotencyKey string
	Conditions     []keyvalue.Condition
}

type HeadOperation struct {
	GenerationOperation
	EnvironmentID        string
	RouteID              string
	RouteConditions      []keyvalue.Condition
	ConnectionGeneration uint64
	HeadRevision         uint64
	HeadSHA              string
}

type CleanupOperation struct {
	GenerationOperation
	Attempt              uint64
	EnvironmentID        string
	EnvironmentCreateKey string
	ServiceID            string
	RouteID              string
	RouteCreateKey       string
}

type NativeStatus uint8

const (
	NativePending NativeStatus = iota + 1
	NativeCompleted
	NativeFailed
)

// Completion and terminal failure both require durable, exact-owner native
// conditions, excluding the caller's inherited guards. Completion with zero
// effects must prove no effect was accepted.
type NativeReceipt struct {
	Status     NativeStatus
	Conditions []keyvalue.Condition
	// FailureTaskID identifies reusable native Work for Task Retry. Conditions
	// carries its terminal revision.
	FailureTaskID string
	// ReleaseLease is the allocator's exact guarded write for a completed
	// Environment deletion. Preview retirement is the only transaction that
	// may commit this write.
	ReleaseLease workqueue.Change
}

type EnvironmentReceipt struct {
	NativeReceipt
	EnvironmentID string
}

type ZoneReceipt struct {
	NativeReceipt
	ZoneID string
}

type ServiceReceipt struct {
	NativeReceipt
	ServiceID string
}

// Provisioner uses the existing native Environment/Zone/Service owners.
// Service creation publishes desired state only. DeleteEnvironment recovers any
// accepted Create by EnvironmentCreateKey even if the caller lost its response.
// When retry is authorized, it advances the original failed native Task.
type Provisioner interface {
	EnsureEnvironment(context.Context, GenerationOperation) (EnvironmentReceipt, error)
	EnsureZone(ctx context.Context, operation GenerationOperation, environmentID string) (ZoneReceipt, error)
	EnsureService(
		ctx context.Context,
		operation GenerationOperation,
		environmentID, zoneID string,
	) (ServiceReceipt, error)
	DeleteEnvironment(context.Context, CleanupOperation) (NativeReceipt, error)
}

type ReleaseReceipt struct {
	NativeReceipt
	ServiceID    string
	DeploymentID string
	HeadSHA      string
	ImageDigest  string
}

type RouteReceipt struct {
	NativeReceipt
	RouteID string
}

// Delivery advances the trusted workflow, verifies its artifact and exact
// digest, then uses native Fetch and Deploy. A serving receipt must prove the
// verified PR head's own successful, ready native Release. RetireDelivery must
// settle started native effects and retire generation-owned build authority.
type Delivery interface {
	EnsureRelease(ctx context.Context, operation HeadOperation, serviceID string) (ReleaseReceipt, error)
	RetireDelivery(context.Context, CleanupOperation) (NativeReceipt, error)
}

// Hostnames publishes only the immutable Profile hostname and preserves all
// unrelated Routes. WithdrawHostname waits for or recovers accepted publication
// and proves exact removal or no acceptance before cleanup can proceed.
type Hostnames interface {
	EnsureRoute(ctx context.Context, operation HeadOperation, serviceID string) (RouteReceipt, error)
	PublishHostname(
		ctx context.Context,
		operation HeadOperation,
		release ReleaseReceipt,
		routeID string,
	) (NativeReceipt, error)
	WithdrawHostname(context.Context, CleanupOperation) (NativeReceipt, error)
}

// LifecycleKey identifies the native ownership records for this generation.
func (state State) LifecycleKey() string { return generationKey(state, "owner", 0) }

// RouteCreateKey identifies the native Route acceptance for this generation.
func (state State) RouteCreateKey() string { return generationKey(state, StageRoute, 0) }

// EnvironmentCreateKey binds the original generation-owned native Create.
func (state State) EnvironmentCreateKey() string { return generationKey(state, StageEnvironment, 0) }

// EnvironmentRemovalKey changes only when an explicit review replaces a
// removal conclusively rejected before publishing any Work.
func (state State) EnvironmentRemovalKey() string {
	return generationKey(state, StageDeleteEnvironment, state.RemovalAttempt)
}

func generationKey(state State, stage Stage, head uint64) string {
	identity := fmt.Sprintf("%s/%d/%d", state.Identity.PreviewID(), state.Generation, head)
	digest := sha256.Sum256([]byte(identity))
	return fmt.Sprintf("pr-preview.%s.%x", stage, digest)
}

func profileFor(state State, policy CapturedPolicy) Profile {
	domain := policy.PreviewDomain
	if !dnsname.Valid(domain) {
		return Profile{}
	}
	return Profile{PresetID: policy.PresetID, CIDRPool: policy.CIDRPool,
		Hostname: fmt.Sprintf(
			"pr-%d-%s-%d.%s",
			state.Identity.Number,
			state.Identity.PreviewID()[:12],
			state.Generation,
			domain,
		)}
}
