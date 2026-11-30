package gitpreviewdelivery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/AlanD20/groundplane/internal/common/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewpublication"
	"github.com/AlanD20/groundplane/internal/controller/previewruntime"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/scripts"
)

func (authority *TargetAuthority) captureNativeTarget(
	ctx context.Context,
	operation gitpreview.HeadOperation,
	serviceID string,
	scope releasequeries.ReleasePlanningScope,
	owner ownedEnvironment,
	preset gitpreviewpreset.Preset,
	approved []string,
) ([]keyvalue.Condition, error) {
	environmentID, revision := operation.EnvironmentID, scope.ReadRevision
	input, found, err := blueprints.ReadCurrentDesiredInput(ctx, authority.store, environmentID, revision)
	if err != nil {
		return nil, err
	}
	if !found || input.ReadRevision != revision || input.Revision != scope.Compose.Revision ||
		input.Record.RevisionID != scope.Compose.Record.RevisionID || input.Record.RenderGeneration != scope.Compose.Record.RenderGeneration ||
		!isolatedDeclaration(input.Record.Input, owner.pool, operation.RouteID != "") ||
		!isolatedProjection(scope.Compose.Record, environmentID, serviceID, owner.pool, preset) {
		return nil, deploymentDenied("Preview Release requires its exact isolated Zone, Service, and reviewed preset")
	}
	entries, entryGuards, err := previewruntime.Capture(
		ctx,
		authority.store,
		environmentID,
		revision,
		scope.Compose.Record.Entries,
		approved,
	)
	if err != nil {
		return nil, err
	}
	if len(entries) != len(input.Record.Input.Entries) ||
		!previewruntime.ValidateAuthoredEntries(input.Record.Input.Entries, approved) {
		return nil, deploymentDenied("Preview authored Entries differ from their encrypted references")
	}
	for _, entry := range entries {
		if _, ok := input.Record.Input.Entries[entry.Name]; !ok {
			return nil, deploymentDenied("Preview authored Entries differ from their encrypted references")
		}
	}
	if err := checkIsolatedCompose(ctx, scope.Compose.Record, scope.Environment.Record.VolumeDir, serviceID, len(entries) != 0); err != nil {
		return nil, err
	}
	services, err := authority.releases.LoadPlanningServices(ctx, scope, []string{serviceID})
	if err != nil {
		return nil, err
	}
	if len(services) != 1 || services[0].Service.Revision != input.Revision ||
		services[0].Service.Record.EnvironmentID != environmentID || services[0].Service.Record.BackingNetworkID != "" ||
		!previewServiceMatches(services[0].Service.Record.Desired, serviceID, preset) {
		return nil, deploymentDenied("Preview Release would select a different native Service")
	}
	attaches, err := authority.releases.LoadPlanningAttaches(ctx, scope)
	if err != nil {
		return nil, err
	}
	if len(attaches) != 0 {
		return nil, deploymentDenied("Preview deployment cannot use backing connections")
	}
	route, err := authority.routeGuard(ctx, operation, serviceID, preset.Port, scope.Compose.Record, revision)
	if err != nil {
		return nil, err
	}
	store, err := authority.configurationGuards(
		ctx,
		environmentID,
		serviceID,
		input.Record.RevisionID,
		revision,
		entries,
	)
	if err != nil {
		return nil, err
	}
	return append(
		append(store, entryGuards...),
		route,
		keyvalue.Condition{Key: blueprints.EnvironmentBlueprintHeadKey(environmentID), ModRevision: input.Revision},
		keyvalue.Condition{
			Key:         hierarchy.EnvironmentMutationEpochKey(environmentID),
			ModRevision: scope.EnvironmentEpochRevision,
		},
		keyvalue.Condition{Key: hierarchy.EnvironmentOperationLockKey(environmentID)},
		keyvalue.Condition{Key: deletions.TombstoneKey("service", serviceID)},
	), nil
}

func isolatedDeclaration(input core.BlueprintDesiredInput, pool string, hasRoute bool) bool {
	hasRuntimeDependencies := len(input.Attachments) != 0 || len(input.Scripts) != 0 ||
		len(input.DNS) != 0 || input.Backup != nil
	hasExternalConfiguration := len(input.RuntimeFiles) != 0 || len(input.Requires) != 0
	validRoutes := len(input.Routes) <= 1 && (len(input.Routes) == 1) == hasRoute
	if input.NetworkPool != pool || hasRuntimeDependencies || hasExternalConfiguration ||
		len(input.ReleaseGroups) != 0 || !validRoutes {
		return false
	}
	for _, component := range input.Components {
		isolatedKind := component.Implementation == core.ComponentKindIngressCaddy ||
			component.Implementation == core.ComponentKindEdgeCloudflare
		if !isolatedKind ||
			component.Enabled ||
			component.Settings.SecretID != "" ||
			component.Settings.TokenEntry != "" ||
			component.ImplementationConfig.CaddyfileTemplate != "" {
			return false
		}
	}
	return true
}

func isolatedProjection(projection environmentprojection.EnvironmentComposeProjection,
	environmentID, serviceID, pool string, preset gitpreviewpreset.Preset,
) bool {
	if projection.EnvironmentID != environmentID || projection.BackingRuntime != nil ||
		len(projection.RuntimeFiles) != 0 || len(projection.Volumes) != 0 || len(projection.VolumeMounts) != 0 ||
		projection.Backup != nil || len(projection.Authored) != 0 || len(projection.Resolved) != 0 ||
		len(
			projection.ManagedComponentRuntimeSources,
		) != 0 || len(projection.DesiredServices) != 1 || len(projection.DesiredZones) != 1 {
		return false
	}
	for _, component := range projection.Components {
		if component.Desired.Enabled || len(component.Runtime.GeneratedServices) != 0 ||
			component.Desired.Owner != core.ComponentOwnerEnvironment || component.Desired.OwnerID != environmentID ||
			component.Desired.Kind != core.ComponentKindIngressCaddy &&
				component.Desired.Kind != core.ComponentKindEdgeCloudflare {
			return false
		}
	}
	zone, service := projection.DesiredZones[0], projection.DesiredServices[0]
	return zone.EnvironmentID == environmentID && zone.Desired.OwnerKind == core.ZoneOwnerEnvironment &&
		zone.Desired.OwnerID == environmentID && zone.Desired.Name == "preview" && zone.Desired.Subnet == pool &&
		zone.Desired.Internal && !zone.Desired.AllowGPDNS &&
		service.EnvironmentID == environmentID && service.BackingNetworkID == "" && previewServiceMatches(service.Desired, serviceID, preset)
}

func previewServiceMatches(service core.Service, id string, preset gitpreviewpreset.Preset) bool {
	expected := core.Service{
		ID: id, Name: "preview", Image: preset.Image, Zones: []string{"preview"}, Strategy: core.StrategyRecreate,
		OnFailure: core.OnFailureSwitchBack, Replicas: 1, Restart: "unless-stopped", Expose: []string{fmt.Sprint(preset.Port)},
		Resources: core.Resources{Mem: fmt.Sprintf("%dm", preset.MemoryMiB), CPUs: float64(preset.CPUMillicore) / 1000},
		Healthcheck: core.Healthcheck{
			Test: []string{"CMD", "curl", "--fail", "--silent", "--show-error", "--max-time", "2",
				fmt.Sprintf("http://127.0.0.1:%d%s", preset.Port, preset.HealthPath)},
			Interval: "5s", Timeout: "3s", Retries: 6,
		},
	}
	want, err := json.Marshal(expected)
	if err != nil {
		return false
	}
	got, err := json.Marshal(service)
	defer clear(got)
	return err == nil && bytes.Equal(got, want)
}

func (authority *TargetAuthority) routeGuard(ctx context.Context, operation gitpreview.HeadOperation,
	serviceID string, port uint16, projection environmentprojection.EnvironmentComposeProjection, revision int64,
) (keyvalue.Condition, error) {
	owner, err := gitpreviewpublication.ReadRouteOwnership(ctx, authority.store, operation.LifecycleKey, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	key := gitpreviewpublication.RouteOwnershipKey(operation.LifecycleKey)
	if operation.RouteID == "" && owner.Revision == 0 && len(projection.DesiredRoutes) == 0 {
		return keyvalue.Condition{Key: key}, nil
	}
	if owner.Revision <= 0 || len(projection.DesiredRoutes) != 1 || owner.Record.Generation != operation.Generation ||
		owner.Record.EnvironmentID != operation.EnvironmentID || owner.Record.HostID != authority.edgeHostID ||
		owner.Record.RouteID != operation.RouteID || owner.Record.Hostname != operation.Profile.Hostname ||
		owner.Record.ServiceID != serviceID || owner.Record.Port != port {
		return keyvalue.Condition{}, deploymentDenied("Preview Route is not owned by this generation")
	}
	projectionRoute := projection.DesiredRoutes[0]
	route := projectionRoute.Desired
	if projectionRoute.EnvironmentID != operation.EnvironmentID || route.ID != operation.RouteID ||
		route.TargetServiceID != serviceID || route.Host != operation.Profile.Hostname || route.TargetPort != port ||
		route.Path != "/" || route.Exposure != "public" {
		return keyvalue.Condition{}, deploymentDenied("Preview Route differs from its reviewed target")
	}
	return keyvalue.Condition{Key: key, ModRevision: owner.Revision}, nil
}

func (authority *TargetAuthority) configurationGuards(ctx context.Context, environmentID, serviceID, desiredID string,
	revision int64, entries []taskmaterialization.GeneratedEnvironmentEntryReference,
) ([]keyvalue.Condition, error) {
	keys := []string{
		blueprints.EnvironmentBlueprintRootKey(environmentID, desiredID),
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(environmentID, desiredID),
		runtimeconfiguration.HeadKey(environmentID),
		environmentprojection.EnvironmentComposeProjectionStorageKey(environmentID),
	}
	read, err := authority.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil || len(read.Values) != len(keys) || read.ReadRevision != revision {
		return nil, deploymentDenied("Preview Release configuration snapshot is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	guards := make([]keyvalue.Condition, 0, len(keys)+2)
	for index, key := range keys {
		row := read.Values[index]
		if row == nil && index < 2 ||
			row != nil && (row.Key != key || row.ModRevision <= 0 || row.ModRevision > revision) {
			return nil, deploymentDenied("Preview Release configuration snapshot is inconsistent")
		}
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(row)})
	}
	if head := read.Values[2]; head != nil {
		ref, err := runtimeconfiguration.DecodeReference(head.Value)
		if err != nil {
			return nil, err
		}
		configuration, err := runtimeconfiguration.New(authority.store)
		if err != nil {
			return nil, err
		}
		snapshot, err := configuration.Load(ctx, ref, revision)
		if err != nil {
			return nil, err
		}
		if snapshot.EnvironmentID != environmentID {
			return nil, deploymentDenied("Preview Release has unapproved runtime configuration")
		}
		if err := previewruntime.ValidatePriorFiles(ctx, authority.store, snapshot.Files, environmentID, serviceID, revision, entries); err != nil {
			return nil, err
		}
	} else if read.Values[3] != nil {
		return nil, deploymentDenied("Preview applied Environment has no acknowledged configuration")
	}
	active, err := scripts.ReadActiveScriptSet(ctx, authority.store, environmentID, revision)
	if err != nil {
		return nil, err
	}
	prefix := scripts.ScriptSetOwnerPrefix(environmentID, active.Record.GenerationID)
	page, err := authority.store.Range(ctx, keyvalue.RangeRequest{Prefix: prefix, Limit: 1, Revision: revision})
	if err != nil {
		return nil, err
	}
	if active.Revision <= 0 || active.ReadRevision != revision || page == nil || page.ReadRevision != revision ||
		len(page.Values) != 0 || page.More {
		return nil, deploymentDenied("Preview deployment cannot use scripts or release hooks")
	}
	return append(
		guards,
		keyvalue.Condition{Key: scripts.ScriptSetActiveKey(environmentID), ModRevision: active.Revision},
		keyvalue.Condition{Key: prefix, Prefix: true},
	), nil
}
