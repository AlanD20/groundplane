package backingservices

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"google.golang.org/protobuf/proto"
)

func (compiler *InstanceRestoreDesiredCompiler) CompileManagedRollbackPublication(
	ctx context.Context,
	view workqueue.ResumeView,
	source backingchange.ManagedPostgresRollbackSource,
) (environmentprojection.EnvironmentComposeProjection, workqueue.Change, error) {
	var zero environmentprojection.EnvironmentComposeProjection
	task, attempt := view.Work.Task, view.Attempt.Attempt
	if compiler == nil || !view.ActiveAttempt || !view.CanSettleResult() ||
		view.Work.ReadRevision != source.ReadRevision ||
		task.Task.Action != workexecution.ActionRollback ||
		task.Task.Intent != source.Approval ||
		attempt.Input != source.Approval ||
		task.Task.TargetID != source.Forward.BackingProject ||
		view.Work.Item.Item.TargetID != source.Forward.Service {
		return zero, workqueue.Change{}, invalidPostgresRollback()
	}
	compiled, err := compiler.CompileManagedRollbackDesired(ctx, source, task.Task.ID)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	if compiled.ReverseAuthority != attempt.Input {
		return zero, workqueue.Change{}, invalidPostgresRollback()
	}
	marker, markerGuards, err := compiler.queue.ReadAcceptedTaskReplay(ctx, task, source.ReadRevision)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	if marker.Locator.Method != http.MethodPost || marker.Locator.Route != PostgresRollbackApplyRoute ||
		marker.Locator.ScopeKind != idempotency.IdempotencyScopeProject || marker.Locator.ScopeID != source.Forward.BackingProject {
		return zero, workqueue.Change{}, invalidPostgresRollback()
	}
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(compiled.Projection)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	publication, err := desiredauthoring.PrepareValues(
		compiled.Desired,
		&compiled.Projection,
		compiled.Owned,
		marker,
		compiled.BaselineRevisionID,
		compiled.BaselineHeadRevision,
		compiled.EnvironmentRevision,
		dependency,
	)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	guards, err := backingchange.JoinPostgresCredentialReadConditions(
		publication.Conditions,
		markerGuards,
		compiled.Conditions,
	)
	if err != nil {
		keyvalue.ClearMutationValues(publication.Mutations)
		return zero, workqueue.Change{}, err
	}
	return compiled.Projection, workqueue.Change{Conditions: guards, Mutations: publication.Mutations}, nil
}

// ManagedPostgresRollbackDesired describes the new logical Blueprint revision.
// The terminal publisher must separately join a fresh Managed installation
// receipt to the retained physical artifact and the reverse Envoy epoch.
type ManagedPostgresRollbackDesired struct {
	Desired              environmentprojection.EnvironmentDesiredInput
	Projection           environmentprojection.EnvironmentComposeProjection
	Owned                environmentprojection.EnvironmentOwnedIdentities
	ReverseAuthority     workexecution.Input
	BaselineRevisionID   string
	BaselineHeadRevision int64
	EnvironmentRevision  int64
	Conditions           []keyvalue.Condition
}

// CompileManagedRollbackDesired reopens the historical and current Blueprint
// at the reviewed revision. The logical render advances independently of the
// retained Docker workload and has no Agent execution authority.
func (compiler *InstanceRestoreDesiredCompiler) CompileManagedRollbackDesired(ctx context.Context,
	source backingchange.ManagedPostgresRollbackSource, taskID string,
) (ManagedPostgresRollbackDesired, error) {
	var zero ManagedPostgresRollbackDesired
	forward, original, current := source.Forward, source.Original, source.Current
	if compiler == nil || ctx == nil || source.ReadRevision <= 0 || ids.Validate(ids.KindTask, taskID) != nil ||
		taskID == source.ForwardAttempt.TaskID || source.OriginalDesired.EnvironmentID != forward.Environment ||
		source.OriginalDesired.RenderGeneration != original.RenderGeneration ||
		source.OriginalFence.ContainerID != original.Primary.ContainerID || source.OriginalFence.Status != "exited" ||
		!source.OriginalFence.RestartDisabled || source.OriginalFence.ExitCode != 0 ||
		!source.OriginalFence.StartedAt.Equal(
			original.Primary.StartedAt,
		) || source.OriginalFence.Storage != original.PrimaryStorage {
		return zero, invalidPostgresRollback()
	}
	var retirement []change.ManagedPostgresRollbackRetirement
	if forward.Operation == change.ChangeRuntime {
		retirement = append(retirement, source.Authority.Retirement)
	}
	_, reverse, err := change.CaptureManagedPostgresRollbackAuthority(
		source.Plan,
		forward,
		source.Cutover,
		source.Endpoint,
		current,
		original,
		source.OriginalFence.FinishedAt,
		retirement...)
	if err != nil {
		return zero, err
	}
	baseline, err := compiler.readInstanceRestoreDesiredBaseline(ctx, forward, source.ReadRevision)
	if err != nil {
		return zero, err
	}
	head := keyvalue.Condition{
		Key:         blueprints.EnvironmentBlueprintHeadKey(forward.Environment),
		ModRevision: baseline.desired.Revision,
	}
	if baseline.desired.Record.RevisionID != source.ForwardAttempt.TaskID ||
		baseline.desired.Revision <= current.OwnerHeadRevision ||
		baseline.desired.Record.RenderGeneration != current.RenderGeneration ||
		!slices.Contains(source.Conditions, head) {
		return zero, invalidPostgresRollback()
	}
	historical, historicalGuards, err := compiler.readPostgresRollbackDesired(
		ctx,
		source.OriginalDesired,
		source.Conditions,
		source.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if err := validateManagedRollbackDesiredBasis(baseline, historical, source); err != nil {
		return zero, err
	}
	compiled, err := renderManagedRollbackDesired(ctx, baseline, historical, source, taskID)
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(source.Conditions, append(historicalGuards, head, keyvalue.Condition{
		Key: hierarchy.EnvironmentKey(forward.Environment), ModRevision: baseline.environmentRevision,
	}))
	if err != nil {
		return zero, err
	}
	compiled.ReverseAuthority, compiled.Conditions = reverse, guards
	compiled.BaselineRevisionID, compiled.BaselineHeadRevision = baseline.desired.Record.RevisionID, baseline.desired.Revision
	compiled.EnvironmentRevision = baseline.environmentRevision
	return compiled, nil
}

func validateManagedRollbackDesiredBasis(baseline instanceRestoreDesiredBaseline, historical postgresRollbackDesired,
	source backingchange.ManagedPostgresRollbackSource,
) error {
	original, current, forward := source.Original, source.Current, source.Forward
	selected := source.OriginalPostgres
	artifact, workload, err := backingpostgresruntime.Select(selected)
	digest := sha256.Sum256(selected.Artifact)
	if err != nil || selected.ServiceID != forward.Service || selected.EnvironmentID != forward.Environment ||
		selected.LocalImageID != original.Primary.ImageID || original.PrimaryArtifactSHA256 != hex.EncodeToString(digest[:]) ||
		artifact.GetArtifactId() != original.PrimaryArtifactID || artifact.GetAuthorizedVolumeDir() != baseline.volumeDir ||
		workload.GetServiceId() != original.Primary.ServiceID || workload.GetComposeName() != original.Primary.ComposeName ||
		!bytes.Equal(source.OriginalApplied.ComposeArtifact, selected.Artifact) ||
		!bytes.Equal(source.OriginalApplied.NormalizedCompose, historical.projection.NormalizedCompose) ||
		!bytes.Equal(historical.desired.Input.NormalizedCompose, historical.projection.NormalizedCompose) ||
		historical.desired.RenderGeneration >= current.RenderGeneration ||
		!matchesManagedRollbackFacade(historical.projection, historical.owned, original) ||
		!matchesManagedRollbackFacade(baseline.projection, baseline.owned, current) ||
		!samePostgresRollbackVolumeOwnership(historical.owned.Volumes, baseline.owned.Volumes,
			original.Primary.DataVolumeID, current.Primary.DataVolumeID) ||
		!samePostgresRollbackOwnedIdentities(historical.owned, baseline.owned) {
		return invalidPostgresRollback()
	}
	ownedVolumes := make(map[string]string, len(historical.owned.Volumes))
	for _, volume := range historical.owned.Volumes {
		ownedVolumes[volume.ID] = volume.Name
	}
	additional, err := executionplan.BackingPostgresPriorAdditionalVolumes(
		artifact,
		workload,
		original.Primary.DataVolumeID,
		ownedVolumes,
	)
	if err != nil || len(historical.projection.VolumeMounts) != 1+len(additional) {
		return invalidPostgresRollback()
	}
	for _, mount := range additional {
		if !slices.Contains(historical.projection.VolumeMounts, environmentprojection.EnvironmentServiceVolumeMount{
			ServiceID: forward.Service, VolumeID: mount.VolumeID, Target: mount.Target, ReadOnly: mount.ReadOnly,
		}) {
			return invalidPostgresRollback()
		}
	}
	return nil
}

func matchesManagedRollbackFacade(projection environmentprojection.EnvironmentComposeProjection,
	owned environmentprojection.EnvironmentOwnedIdentities, topology change.ManagedPostgresTopology,
) bool {
	if projection.EnvironmentID != topology.Primary.EnvironmentID || len(projection.DesiredServices) != 1 ||
		len(projection.DesiredZones) != 1 || len(owned.Services) != 1 || len(owned.Networks) != 1 ||
		!instanceRestoreOwnedVolumesMatch(projection.Volumes, owned.Volumes) {
		return false
	}
	data, found := selectInstanceRestoreDataMount(projection, topology.ServiceID, topology.Primary.DataVolumeID)
	if !found {
		return false
	}
	service, zone, volume := projection.DesiredServices[0], projection.DesiredZones[0], projection.Volumes[data.volume]
	return service.Desired.ID == topology.ServiceID && service.BackingNetworkID == topology.ConsumerNetwork.ID &&
		service.Desired.Adapter == "postgres" && service.Desired.AdapterVersion == "16" &&
		owned.Services[0].ID == service.Desired.ID && owned.Services[0].Name == service.Desired.Name &&
		zone.Desired.ID == service.BackingNetworkID && zone.Desired.OwnerID == topology.Primary.ProjectID &&
		owned.Networks[0].ID == zone.Desired.ID && owned.Networks[0].Name == zone.Desired.Name &&
		volume.ID == topology.Primary.DataVolumeID && volume.Key == topology.Primary.DataVolumeKey
}

func renderManagedRollbackDesired(
	ctx context.Context,
	baseline instanceRestoreDesiredBaseline,
	historical postgresRollbackDesired,
	source backingchange.ManagedPostgresRollbackSource,
	taskID string,
) (ManagedPostgresRollbackDesired, error) {
	var zero ManagedPostgresRollbackDesired
	next := baseline.desired.Record.RenderGeneration + 1
	desired, err := environmentprojection.NewEnvironmentDesiredInput(
		source.Forward.Environment,
		taskID,
		next,
		historical.desired.Input,
	)
	if err != nil {
		return zero, err
	}
	owned := environmentprojection.CloneEnvironmentOwnedIdentities(historical.owned)
	owned.RevisionID, owned.RenderGeneration = taskID, next
	if err := environmentprojection.ValidateEnvironmentOwnedIdentities(owned); err != nil {
		return zero, err
	}
	project, err := composerender.LoadNormalizedEnvironmentDesiredProject(ctx, desired, owned)
	if err != nil {
		return zero, err
	}
	service, network := owned.Services[0], owned.Networks[0]
	at, err := ids.Timestamp(ids.KindTask, taskID)
	if err != nil {
		return zero, err
	}
	artifact, err := composerender.RenderCompose(composerender.ComposeRenderInput{
		Project: project, ArtifactID: ids.DeriveAt(ids.KindConfig, at, taskID, "managed-postgres-rollback-desired"),
		ProjectOwnerKind: composerender.ComposeProjectOwnerBacking, ProjectID: source.Forward.BackingProject,
		EnvironmentID: desired.EnvironmentID, PlanID: source.Plan.Request.ID, RenderGeneration: next,
		AuthorizedVolumeDir: baseline.volumeDir, Identities: composeidentity.Snapshot{
			Services: []composeidentity.Resource{
				{ID: service.ID, Name: service.Name, PostgresToolsImage: service.PostgresToolsImage},
			},
			Networks: []composeidentity.Resource{{ID: network.ID, Name: network.Name}},
			Volumes:  composerender.ComposeVolumeResourceIdentities(historical.projection.Volumes),
		},
	})
	if err != nil {
		return zero, err
	}
	projection := environmentprojection.CloneEnvironmentComposeProjection(historical.projection)
	projection.RevisionID, projection.RenderGeneration = taskID, next
	projection.BackingRuntime, projection.ManagedPostgresProvision = nil, nil
	projection.ComposeArtifact, err = (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		return zero, errs.Wrap(errs.KindInternal, err)
	}
	if err := environmentprojection.ValidateEnvironmentComposeProjection(projection); err != nil {
		return zero, err
	}
	return ManagedPostgresRollbackDesired{Desired: desired, Projection: projection, Owned: owned}, nil
}
