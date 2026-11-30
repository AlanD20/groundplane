// Package gitpreviewprovision binds preview lifecycle effects to native owners.
package gitpreviewprovision

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const workloadName = "preview"

type EnvironmentOwner interface {
	CreatePreviewEnvironment(ctx context.Context, input environment.CreateEnvironmentInput, key string,
		guards []keyvalue.Condition, previewID string, generation uint64, dedicatedPool string) (idempotency.IdempotencyResponse, error)
}

// ZoneOwner must fence both first-time initialization and publication. An
// absent head permits only the exact empty head initialized by this call.
// Replays return the native idempotency result before attempting writes.
type ZoneOwner interface {
	CreateZoneGuarded(ctx context.Context, input api.ZoneCreate, key string,
		baselineHead int64, guards []keyvalue.Condition) (idempotency.IdempotencyResponse, error)
}

// ServiceOwner publishes desired state only and must fence that publication.
// The native expected head check prevents consuming a different Zone revision.
type ServiceOwner interface {
	CreateServiceGuarded(ctx context.Context, input api.ServiceCreate, key string,
		baselineHead int64, guards []keyvalue.Condition) (idempotency.IdempotencyResponse, error)
}

type Teardown interface {
	DeleteEnvironment(context.Context, gitpreview.CleanupOperation) (gitpreview.NativeReceipt, error)
}

// Ownership returns positive exact-generation lease evidence, bound to the
// original Environment and its native Create Task in this Project.
type Ownership interface {
	ReadPreviewEnvironmentOwnership(ctx context.Context, environmentID, previewID string,
		generation uint64, dedicatedPool string) ([]keyvalue.Condition, error)
}

type Presets interface {
	ReadReviewedPreset(
		ctx context.Context,
		tenantID, projectID, id string,
	) (gitpreviewpreset.Preset, []keyvalue.Condition, error)
}

type hierarchyReader interface {
	GetProject(context.Context, string) (keyvalue.Versioned[hierarchy.ProjectRecord], error)
	GetEnvironment(context.Context, string) (keyvalue.Versioned[hierarchy.EnvironmentRecord], error)
}

type desiredReader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error)
}

type Adapter struct {
	environments EnvironmentOwner
	zones        ZoneOwner
	services     ServiceOwner
	teardown     Teardown
	ownership    Ownership
	presets      Presets
	hierarchy    hierarchyReader
	desired      desiredReader
	tasks        *workqueue.Repository
}

var _ gitpreview.Provisioner = (*Adapter)(nil)

func New(environments EnvironmentOwner, zones ZoneOwner, services ServiceOwner, teardown Teardown,
	ownership Ownership, presets Presets, hierarchy hierarchyReader, desired desiredReader, tasks *workqueue.Repository,
) (*Adapter, error) {
	if environments == nil || zones == nil || services == nil || teardown == nil || ownership == nil ||
		presets == nil || hierarchy == nil || desired == nil || tasks == nil {
		return nil, errs.New(errs.KindInternal, "Preview provisioning owners are required")
	}
	return &Adapter{environments: environments, zones: zones, services: services, teardown: teardown,
		ownership: ownership, presets: presets, hierarchy: hierarchy, desired: desired, tasks: tasks}, nil
}

func (adapter *Adapter) EnsureEnvironment(
	ctx context.Context,
	operation gitpreview.GenerationOperation,
) (gitpreview.EnvironmentReceipt, error) {
	_, guards, err := adapter.preset(ctx, operation, gitpreview.StageEnvironment)
	if err != nil {
		return gitpreview.EnvironmentReceipt{}, err
	}
	project, err := adapter.hierarchy.GetProject(ctx, operation.Identity.ProjectID)
	if err != nil {
		return gitpreview.EnvironmentReceipt{}, err
	}
	if project.Revision <= 0 || project.Record.ID != operation.Identity.ProjectID ||
		project.Record.TenantID != operation.Identity.TenantID ||
		project.Record.Kind != hierarchy.ProjectKindTenant ||
		project.Record.DeletionTaskID != "" {
		return gitpreview.EnvironmentReceipt{}, conflict("Preview Project ownership changed")
	}
	guards = append(
		guards,
		keyvalue.Condition{Key: hierarchy.ProjectKey(project.Record.ID), ModRevision: project.Revision},
	)
	response, err := adapter.environments.CreatePreviewEnvironment(ctx, environment.CreateEnvironmentInput{
		ProjectID: project.Record.ID, Name: EnvironmentName(operation.Identity, operation.Generation),
	}, operation.IdempotencyKey, guards, operation.Identity.PreviewID(), operation.Generation, operation.Profile.CIDRPool)
	if err != nil {
		return gitpreview.EnvironmentReceipt{}, err
	}
	var accepted api.TaskAccepted
	if response.Status != http.StatusAccepted || json.Unmarshal(response.Body, &accepted) != nil ||
		ids.Validate(ids.KindTask, accepted.TaskID) != nil {
		return gitpreview.EnvironmentReceipt{}, conflict("Preview Environment creation receipt is invalid")
	}
	return adapter.environmentReceipt(ctx, operation, accepted.TaskID)
}

func (adapter *Adapter) environmentReceipt(
	ctx context.Context,
	operation gitpreview.GenerationOperation,
	taskID string,
) (gitpreview.EnvironmentReceipt, error) {
	stored, _, err := adapter.tasks.ReadTask(ctx, taskID, 0)
	if err != nil {
		return gitpreview.EnvironmentReceipt{}, err
	}
	task := stored.Task
	if stored.Revision <= 0 || task.ID != taskID || task.Action != workexecution.ActionCreate ||
		ids.Validate(
			ids.KindEnvironment,
			task.TargetID,
		) != nil || task.TargetName != EnvironmentName(operation.Identity, operation.Generation) ||
		task.Scope != (workexecution.Scope{TenantID: operation.Identity.TenantID, ProjectID: operation.Identity.ProjectID, EnvironmentID: task.TargetID}) ||
		task.CollectionStartedAt != nil {
		return gitpreview.EnvironmentReceipt{}, conflict("Preview Environment creation Task ownership changed")
	}
	receipt := gitpreview.EnvironmentReceipt{EnvironmentID: task.TargetID, NativeReceipt: gitpreview.NativeReceipt{
		Status: gitpreview.NativePending, Conditions: []keyvalue.Condition{{Key: workqueue.TaskKey(taskID), ModRevision: stored.Revision}},
	}}
	if task.FinishedAt == nil {
		return receipt, nil
	}
	if task.Outcome != workexecution.Succeeded {
		receipt.Status = gitpreview.NativeFailed
		return receipt, nil
	}
	env, guards, err := adapter.ownedEnvironment(ctx, operation, task.TargetID)
	if err != nil {
		return gitpreview.EnvironmentReceipt{}, err
	}
	if env.CreateTaskID != taskID {
		return gitpreview.EnvironmentReceipt{}, conflict("Preview Environment has a different Create Task")
	}
	receipt.Status = gitpreview.NativeCompleted
	receipt.Conditions = append(receipt.Conditions, guards...)
	return receipt, nil
}

func (adapter *Adapter) EnsureZone(
	ctx context.Context,
	operation gitpreview.GenerationOperation,
	environmentID string,
) (gitpreview.ZoneReceipt, error) {
	_, guards, err := adapter.preset(ctx, operation, gitpreview.StageZone)
	if err != nil {
		return gitpreview.ZoneReceipt{}, err
	}
	env, ownership, err := adapter.ownedEnvironment(ctx, operation, environmentID)
	if err != nil {
		return gitpreview.ZoneReceipt{}, err
	}
	declarations, head, err := adapter.declarations(ctx, environmentID)
	if err != nil {
		return gitpreview.ZoneReceipt{}, err
	}
	if len(declarations.DesiredServices) != 0 || len(declarations.DesiredRoutes) != 0 ||
		len(declarations.DesiredZones) > 1 ||
		(len(declarations.DesiredZones) == 1 && !ownedZone(declarations, declarations.DesiredZones[0].Desired.ID, environmentID, env.NetworkPool)) {
		return gitpreview.ZoneReceipt{}, conflict("Preview Zone requires isolated Environment desired state")
	}
	guards = append(guards, ownership...)
	response, err := adapter.zones.CreateZoneGuarded(ctx, api.ZoneCreate{
		EnvironmentID: environmentID, Name: workloadName, Subnet: env.NetworkPool, Internal: true,
	}, operation.IdempotencyKey, head.ModRevision, guards)
	if err != nil {
		return gitpreview.ZoneReceipt{}, err
	}
	var created api.Zone
	if response.Status != http.StatusCreated || json.Unmarshal(response.Body, &created) != nil ||
		created.EnvironmentID != environmentID || !expectedZone(core.Zone{ID: created.ID, Name: created.Name, Subnet: created.Subnet,
		Internal: created.Internal, AllowGPDNS: created.AllowGPDNS, OwnerKind: core.ZoneOwnerKind(created.OwnerKind), OwnerID: created.OwnerID},
		created.ID, environmentID, env.NetworkPool) {
		return gitpreview.ZoneReceipt{}, conflict("Preview Zone creation receipt is invalid")
	}
	declarations, head, err = adapter.declarations(ctx, environmentID)
	if err != nil {
		return gitpreview.ZoneReceipt{}, err
	}
	if !ownedZone(declarations, created.ID, environmentID, env.NetworkPool) || len(declarations.DesiredServices) != 0 {
		return gitpreview.ZoneReceipt{}, conflict("Preview Zone is no longer the only declared resource")
	}
	return gitpreview.ZoneReceipt{ZoneID: created.ID, NativeReceipt: complete(ownership, head)}, nil
}

func (adapter *Adapter) EnsureService(
	ctx context.Context,
	operation gitpreview.GenerationOperation,
	environmentID, zoneID string,
) (gitpreview.ServiceReceipt, error) {
	preset, guards, err := adapter.preset(ctx, operation, gitpreview.StageService)
	if err != nil {
		return gitpreview.ServiceReceipt{}, err
	}
	env, ownership, err := adapter.ownedEnvironment(ctx, operation, environmentID)
	if err != nil {
		return gitpreview.ServiceReceipt{}, err
	}
	declarations, head, err := adapter.declarations(ctx, environmentID)
	if err != nil {
		return gitpreview.ServiceReceipt{}, err
	}
	if !ownedZone(declarations, zoneID, environmentID, env.NetworkPool) || len(declarations.DesiredServices) > 1 ||
		(len(declarations.DesiredServices) == 1 && !expectedService(declarations.DesiredServices[0].Desired, preset)) {
		return gitpreview.ServiceReceipt{}, conflict("Preview Service cannot use the declared Zone")
	}
	guards = append(guards, ownership...)
	response, err := adapter.services.CreateServiceGuarded(
		ctx,
		serviceInput(preset, environmentID),
		operation.IdempotencyKey,
		head.ModRevision,
		guards,
	)
	if err != nil {
		return gitpreview.ServiceReceipt{}, err
	}
	var created api.Service
	if response.Status != http.StatusCreated || json.Unmarshal(response.Body, &created) != nil ||
		ids.Validate(
			ids.KindService,
			created.ID,
		) != nil || created.EnvironmentID != environmentID || created.Name != workloadName || created.Image != preset.Image {
		return gitpreview.ServiceReceipt{}, conflict("Preview Service creation receipt is invalid")
	}
	declarations, head, err = adapter.declarations(ctx, environmentID)
	if err != nil {
		return gitpreview.ServiceReceipt{}, err
	}
	if !ownedZone(declarations, zoneID, environmentID, env.NetworkPool) || len(declarations.DesiredServices) != 1 ||
		declarations.DesiredServices[0].EnvironmentID != environmentID ||
		declarations.DesiredServices[0].Desired.ID != created.ID || !expectedService(declarations.DesiredServices[0].Desired, preset) {
		return gitpreview.ServiceReceipt{}, conflict("Preview Service declaration ownership changed")
	}
	return gitpreview.ServiceReceipt{ServiceID: created.ID, NativeReceipt: complete(ownership, head)}, nil
}

func (adapter *Adapter) DeleteEnvironment(
	ctx context.Context,
	operation gitpreview.CleanupOperation,
) (gitpreview.NativeReceipt, error) {
	return adapter.teardown.DeleteEnvironment(ctx, operation)
}

func (adapter *Adapter) ownedEnvironment(
	ctx context.Context,
	operation gitpreview.GenerationOperation,
	environmentID string,
) (hierarchy.EnvironmentRecord, []keyvalue.Condition, error) {
	stored, err := adapter.hierarchy.GetEnvironment(ctx, environmentID)
	if err != nil {
		return hierarchy.EnvironmentRecord{}, nil, err
	}
	env := stored.Record
	if stored.Revision <= 0 || env.ID != environmentID || env.ProjectID != operation.Identity.ProjectID ||
		env.Name != EnvironmentName(
			operation.Identity,
			operation.Generation,
		) || env.ProvisioningState != hierarchy.EnvironmentProvisioningReady || env.DeletionTaskID != "" ||
		!allocatedPool(operation.Profile.CIDRPool, env.NetworkPool) {
		return hierarchy.EnvironmentRecord{}, nil, conflict("Preview Environment is no longer owned and ready")
	}
	lease, err := adapter.ownership.ReadPreviewEnvironmentOwnership(
		ctx,
		environmentID,
		operation.Identity.PreviewID(),
		operation.Generation,
		operation.Profile.CIDRPool,
	)
	if err != nil {
		return hierarchy.EnvironmentRecord{}, nil, err
	}
	if len(lease) == 0 ||
		!slices.ContainsFunc(
			lease,
			func(condition keyvalue.Condition) bool { return !condition.Prefix && condition.ModRevision > 0 },
		) {
		return hierarchy.EnvironmentRecord{}, nil, conflict("Preview Environment lease evidence is missing")
	}
	environmentCondition := keyvalue.Condition{Key: hierarchy.EnvironmentKey(env.ID), ModRevision: stored.Revision}
	if slices.Contains(lease, environmentCondition) {
		return env, lease, nil
	}
	if slices.ContainsFunc(
		lease,
		func(condition keyvalue.Condition) bool { return condition.Key == environmentCondition.Key },
	) {
		return hierarchy.EnvironmentRecord{}, nil, conflict("Preview Environment changed while reading lease evidence")
	}
	return env, append(slices.Clone(lease), environmentCondition), nil
}

func (adapter *Adapter) declarations(
	ctx context.Context,
	environmentID string,
) (environmentqueries.DeclaredResources, keyvalue.Condition, error) {
	key := blueprints.EnvironmentBlueprintHeadKey(environmentID)
	input, found, err := blueprints.ReadCurrentDesiredInput(ctx, adapter.desired, environmentID, 0)
	if err != nil {
		return environmentqueries.DeclaredResources{}, keyvalue.Condition{}, err
	}
	if !found && input.ReadRevision > 0 {
		return environmentqueries.DeclaredResources{}, keyvalue.Condition{Key: key}, nil
	}
	if input.Revision <= 0 || input.ReadRevision <= 0 {
		return environmentqueries.DeclaredResources{}, keyvalue.Condition{}, conflict(
			"Preview desired state is missing",
		)
	}
	if !isolatedInput(input.Record.Input) {
		return environmentqueries.DeclaredResources{}, keyvalue.Condition{}, conflict(
			"Preview desired state has unapproved configuration",
		)
	}
	resources, found, err := environmentqueries.ReadDeclaredResources(
		ctx,
		adapter.desired,
		environmentID,
		input.ReadRevision,
	)
	if err != nil {
		return environmentqueries.DeclaredResources{}, keyvalue.Condition{}, err
	}
	if !found || resources.Record.EnvironmentID != environmentID {
		return environmentqueries.DeclaredResources{}, keyvalue.Condition{}, conflict(
			"Preview desired state ownership changed",
		)
	}
	return resources.Record, keyvalue.Condition{Key: key, ModRevision: input.Revision}, nil
}

func isolatedInput(input core.BlueprintDesiredInput) bool {
	for _, component := range input.Components {
		if component.Settings.SecretID != "" || component.Settings.TokenEntry != "" ||
			component.ImplementationConfig.CaddyfileTemplate != "" {
			return false
		}
	}
	return len(input.Entries) == 0 && len(input.RuntimeFiles) == 0 && len(input.Requires) == 0 &&
		len(input.Attachments) == 0 && len(input.Routes) == 0 && len(input.DNS) == 0 &&
		len(input.Scripts) == 0 && input.Backup == nil && len(input.ReleaseGroups) == 0
}

func expectedService(service core.Service, preset gitpreviewpreset.Preset) bool {
	input := serviceInput(preset, "")
	return service.Name == workloadName && service.Image == input.Image && service.Replicas == 1 &&
		slices.Equal(service.Zones, input.Zones) && slices.Equal(service.Expose, input.Expose) &&
		slices.Equal(service.Healthcheck.Test, input.Healthcheck.Test) && !service.Healthcheck.Disable &&
		len(service.Environment) == 0 && len(service.Mounts) == 0 && len(service.Command) == 0 &&
		len(service.Entrypoint) == 0 && len(service.DependsOn) == 0 && service.Adapter == ""
}

func complete(ownership []keyvalue.Condition, head keyvalue.Condition) gitpreview.NativeReceipt {
	return gitpreview.NativeReceipt{
		Status:     gitpreview.NativeCompleted,
		Conditions: append(slices.Clone(ownership), head),
	}
}

func ownedZone(declarations environmentqueries.DeclaredResources, zoneID, environmentID, subnet string) bool {
	return len(declarations.DesiredRoutes) == 0 && len(declarations.DesiredZones) == 1 &&
		declarations.DesiredZones[0].EnvironmentID == environmentID &&
		expectedZone(declarations.DesiredZones[0].Desired, zoneID, environmentID, subnet)
}

func expectedZone(zone core.Zone, zoneID, environmentID, subnet string) bool {
	return ids.Validate(ids.KindNetwork, zoneID) == nil && zone.ID == zoneID && zone.Name == workloadName &&
		zone.Internal && !zone.AllowGPDNS && zone.OwnerKind == core.ZoneOwnerEnvironment && zone.OwnerID == environmentID && zone.Subnet == subnet
}

func allocatedPool(dedicated, allocated string) bool {
	pool, poolErr := netip.ParsePrefix(dedicated)
	child, childErr := netip.ParsePrefix(allocated)
	return poolErr == nil && childErr == nil && pool.Addr().Is4() && child.Bits() == 28 &&
		pool.Masked().
			String() ==
			dedicated && child.Masked().String() == allocated && pool.Bits() <= child.Bits() && pool.Contains(child.Addr())
}

// EnvironmentName is the consistent native Create target for provisioning and
// protected teardown replay of this preview generation.
func EnvironmentName(identity gitpreview.Identity, generation uint64) string {
	return fmt.Sprintf("pr-%s-%d", identity.PreviewID()[:24], generation)
}

func conflict(message string) error { return errs.New(errs.KindStateConflict, message) }
