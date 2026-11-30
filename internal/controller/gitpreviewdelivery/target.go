package gitpreviewdelivery

import (
	"context"
	"strings"

	policycontract "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewprovision"
	"github.com/AlanD20/groundplane/internal/controller/gitreleasebridge"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type targetReader interface {
	Get(context.Context, string) (*keyvalue.GetResult, error)
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error)
	Transact(context.Context, []keyvalue.Condition, []keyvalue.Mutation) (keyvalue.TransactionResult, error)
}

type TargetAuthority struct {
	store      targetReader
	policies   *gitpreviewpolicy.Repository
	presets    *gitpreviewpreset.Repository
	releases   *releasequeries.Reader
	leases     *networkreservations.Planner
	placement  PlacementReader
	edgeHostID string
}

// PlacementReader is the same fixed-revision selector used by native Git
// delivery. It proves any incumbent's exact acknowledged Host placement.
type PlacementReader interface {
	CapturePlacementAt(context.Context, gitdelivery.Target, int64) (gitreleasebridge.Placement, error)
}

// NewTargetAuthority permits only the configured local managed edge Host. The
// workflow and PR cannot choose placement or supply deployment configuration.
func NewTargetAuthority(
	store targetReader,
	policies *gitpreviewpolicy.Repository,
	presets *gitpreviewpreset.Repository,
	leases *networkreservations.Planner,
	placement PlacementReader,
	edgeHostID string,
) (*TargetAuthority, error) {
	if store == nil || policies == nil || presets == nil || leases == nil || placement == nil ||
		ids.Validate(ids.KindHost, edgeHostID) != nil {
		return nil, errs.New(errs.KindInternal, "Preview deployment target owners are required")
	}
	return &TargetAuthority{store: store, policies: policies, presets: presets,
		releases: releasequeries.NewReader(store), leases: leases, placement: placement, edgeHostID: edgeHostID}, nil
}

// CaptureTarget inspects the exact desired and runtime inputs used by the
// native Release producer. Conditions enforce the checked snapshot through
// deferred native admission and forward work; the shared allocator CAS applies
// only to admission, because unrelated projects can allocate concurrently.
func (authority *TargetAuthority) CaptureTarget(ctx context.Context, operation gitpreview.HeadOperation,
	serviceID string,
) (BuildPlan, error) {
	if operation.Generation == 0 || operation.HeadRevision == 0 || operation.PolicyRevision <= 0 ||
		ids.Validate(
			ids.KindEnvironment,
			operation.EnvironmentID,
		) != nil || ids.Validate(ids.KindService, serviceID) != nil {
		return BuildPlan{}, denied()
	}
	current, err := authority.policies.Lookup(ctx, operation.Identity.ProjectID, 0)
	if err != nil {
		return BuildPlan{}, err
	}
	if !matchesTargetPolicy(current, operation) {
		return BuildPlan{}, denied()
	}
	guards, err := authority.policies.Conditions(ctx, current)
	if err != nil {
		return BuildPlan{}, err
	}
	revision := current.ReadRevision
	preset, err := authority.presets.Lookup(ctx, operation.Identity.TenantID, operation.Identity.ProjectID,
		operation.Profile.PresetID, revision)
	if err != nil {
		return BuildPlan{}, err
	}
	scope, err := authority.releases.LoadPlanningScopeAtRevision(ctx, operation.EnvironmentID, revision)
	if err != nil {
		return BuildPlan{}, err
	}
	owner, admission, err := authority.ownedEnvironment(ctx, operation, scope)
	if err != nil {
		return BuildPlan{}, err
	}
	host, err := hostbindings.ReadLocal(ctx, authority.store, revision)
	if err != nil {
		return BuildPlan{}, err
	}
	if host.Binding.HostID != authority.edgeHostID {
		return BuildPlan{}, deploymentDenied("Preview deployment does not use the configured local edge Host")
	}
	identity := operation.Identity
	placement, err := authority.placement.CapturePlacementAt(ctx, gitdelivery.Target{
		TenantID: identity.TenantID, ProjectID: identity.ProjectID, EnvironmentID: operation.EnvironmentID, ServiceID: serviceID,
	}, revision)
	if err != nil {
		return BuildPlan{}, err
	}
	if placement.ReadRevision != revision || placement.Remote || placement.HostID != host.Binding.HostID ||
		!previewServiceMatches(placement.Desired, serviceID, preset.Preset) {
		return BuildPlan{}, deploymentDenied("Preview runtime placement differs from its reviewed local target")
	}
	native, err := authority.captureNativeTarget(
		ctx,
		operation,
		serviceID,
		scope,
		owner,
		preset.Preset,
		current.Policy.ApprovedRuntimeSecretNames(),
	)
	if err != nil {
		return BuildPlan{}, err
	}
	guards = append(guards, preset.Condition)
	guards = append(guards, host.Conditions...)
	guards = append(guards, native...)
	guards = append(
		guards,
		owner.condition,
		keyvalue.Condition{
			Key:         hierarchy.EnvironmentKey(operation.EnvironmentID),
			ModRevision: scope.Environment.Revision,
		},
		keyvalue.Condition{Key: hierarchy.TenantKey(operation.Identity.TenantID), ModRevision: scope.Tenant.Revision},
		keyvalue.Condition{Key: deletions.TombstoneKey("environment", operation.EnvironmentID)},
		keyvalue.Condition{Key: deletions.TombstoneKey("tenant", operation.Identity.TenantID)},
	)
	claim := workexecution.Claim{ScopeID: operation.EnvironmentID}
	for _, condition := range placement.Conditions {
		// Native Work acquires its own claim during execution; it must not
		// persist a self-invalidating absence comparison past admission.
		if condition.Key == workqueue.ClaimKey(claim) {
			admission = append(admission, condition)
			continue
		}
		guards = append(guards, condition)
	}
	guards, err = uniqueTargetGuards(guards)
	if err != nil {
		return BuildPlan{}, err
	}
	return BuildPlan{Build: current.Policy.Delivery, BaseRef: current.Policy.BaseRef, Conditions: guards,
		AdmissionConditions: admission}, nil
}

func uniqueTargetGuards(guards []keyvalue.Condition) ([]keyvalue.Condition, error) {
	type key struct {
		path   string
		prefix bool
	}
	unique := make(map[key]int64, len(guards))
	result := make([]keyvalue.Condition, 0, len(guards))
	for _, condition := range guards {
		identity := key{path: condition.Key, prefix: condition.Prefix}
		if revision, found := unique[identity]; found {
			if revision != condition.ModRevision {
				return nil, deploymentDenied("Preview target authority changed during capture")
			}
			continue
		}
		unique[identity] = condition.ModRevision
		result = append(result, condition)
	}
	return result, nil
}

func matchesTargetPolicy(current gitpreviewpolicy.Snapshot, operation gitpreview.HeadOperation) bool {
	identity, policy := operation.Identity, current.Policy
	return current.Revision == operation.PolicyRevision && policy.TenantID == identity.TenantID &&
		policy.ProjectID == identity.ProjectID && policy.PresetID == operation.Profile.PresetID &&
		policy.CIDRPool == operation.Profile.CIDRPool &&
		strings.HasSuffix(operation.Profile.Hostname, "."+policy.HostnameSuffix) &&
		policy.Source == (policycontract.Source{ConnectionID: identity.ConnectionID,
			ScopeKind: identity.Connection.Kind, ScopeID: identity.Connection.ID, Generation: operation.ConnectionGeneration,
			InstallationID: identity.InstallationID, RepositoryID: identity.RepositoryID})
}

type ownedEnvironment struct {
	condition keyvalue.Condition
	pool      string
}

func (authority *TargetAuthority) ownedEnvironment(ctx context.Context, operation gitpreview.HeadOperation,
	scope releasequeries.ReleasePlanningScope,
) (ownedEnvironment, []keyvalue.Condition, error) {
	env := scope.Environment.Record
	identity := operation.Identity
	if scope.Tenant.Record.ID != identity.TenantID || scope.Project.Record.ID != identity.ProjectID ||
		scope.Project.Record.TenantID != identity.TenantID || scope.Project.Record.Kind != hierarchy.ProjectKindTenant ||
		env.ID != operation.EnvironmentID || env.ProjectID != identity.ProjectID ||
		env.Name != gitpreviewprovision.EnvironmentName(identity, operation.Generation) ||
		env.ProvisioningState != hierarchy.EnvironmentProvisioningReady || env.DeletionTaskID != "" {
		return ownedEnvironment{}, nil, denied()
	}
	previewID := identity.PreviewID()
	creation, guard, err := environment.ReadPreviewEnvironmentCreationAt(ctx, authority.store, previewID,
		operation.Generation, scope.ReadRevision)
	if err != nil {
		return ownedEnvironment{}, nil, err
	}
	if creation.Revision <= 0 || creation.Record.CreateTaskID != env.CreateTaskID ||
		creation.Record.DedicatedPool != operation.Profile.CIDRPool ||
		creation.Record.Scope != (workexecution.Scope{TenantID: identity.TenantID, ProjectID: identity.ProjectID, EnvironmentID: env.ID}) {
		return ownedEnvironment{}, nil, deploymentDenied("Preview Environment differs from its generation-owned Create")
	}
	lease, err := authority.leases.ReadPreviewEnvironmentOwnershipAt(ctx, env.ID, previewID, operation.Generation,
		operation.Profile.CIDRPool, scope.ReadRevision)
	if err != nil {
		return ownedEnvironment{}, nil, err
	}
	return ownedEnvironment{condition: guard, pool: env.NetworkPool}, lease, nil
}

func deploymentDenied(message string) error { return errs.New(errs.KindStateConflict, message) }
