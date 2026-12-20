package backingservices

import (
	"bytes"
	"context"
	"net/http"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// CompileManagedPostgresAdoptionPublication prepares the next Blueprint head
// from the guarded incumbent. Native completion adds the applied receipt and
// publishes both projections with the verified primary and stable endpoint.
func (compiler *InstanceRestoreDesiredCompiler) CompileManagedPostgresAdoptionPublication(ctx context.Context,
	view workqueue.ResumeView, approved backingrecords.ManagedPostgresAdoptionAssignmentSnapshot, volumeRoot string,
) (backingrecords.ManagedPostgresAdoptionPublication, error) {
	var zero backingrecords.ManagedPostgresAdoptionPublication
	task, item, attempt := view.Work.Task, view.Work.Item.Item, view.Attempt.Attempt
	revision := view.Work.ReadRevision
	if compiler == nil || keyvalue.ValidateContext(ctx) != nil || revision <= 0 || !view.ActiveAttempt ||
		!view.CurrentExecutor ||
		!isManagedPostgresAdoptionWork(view) ||
		!task.Task.PublicationComplete ||
		task.Task.Stop != nil ||
		task.Task.CollectionStartedAt != nil ||
		task.Task.FinishedAt != nil ||
		item.Phase != workexecution.Running ||
		item.ForwardRevoked ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		attempt.Direction != workexecution.Forward ||
		view.Checkpoint.Record == nil ||
		workexecution.ValidateDelivery(item, attempt) != nil {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	intent, err := approved.Artifacts.Reference(approved.Approved)
	if err != nil || intent != task.Task.Intent || intent != attempt.Input {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	plan := approved.Plan
	reviewed, err := executionplan.OpenPostgresRecoveryCatalogTarget(plan.PriorBytes, plan.Prior, volumeRoot)
	if err != nil {
		return zero, err
	}
	prior, target := reviewed.Predecessor, reviewed.Predecessor.Target
	if task.Task.TargetID != target.ProjectID || item.TargetID != target.ServiceID ||
		task.Task.Scope != (workexecution.Scope{ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID}) ||
		attempt.Executor != plan.Preflight.Actor || attempt.Executor.HostID != prior.HostID {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	baseline, err := compiler.readInstanceRestoreDesiredBaseline(ctx, change.Plan{BackingProject: target.ProjectID,
		Environment: target.EnvironmentID}, revision)
	if err != nil {
		return zero, err
	}
	head := keyvalue.Condition{
		Key:         blueprints.EnvironmentBlueprintHeadKey(target.EnvironmentID),
		ModRevision: baseline.desired.Revision,
	}
	if !slices.Contains(approved.Conditions, head) || !matchesManagedPostgresAdoptionBaseline(baseline, prior) {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	if len(baseline.projection.Volumes) > 1 {
		owned, found, err := blueprints.ReadOwnedIdentitiesRevision(ctx, compiler.store, target.EnvironmentID,
			baseline.desired.Record.RevisionID, revision)
		if err != nil {
			return zero, err
		}
		if !found || owned.ReadRevision != revision || owned.Revision <= 0 ||
			!slices.Contains(approved.Conditions, keyvalue.Condition{
				Key: blueprints.EnvironmentBlueprintOwnedIdentitiesKey(
					target.EnvironmentID,
					baseline.desired.Record.RevisionID,
				),
				ModRevision: owned.Revision,
			}) {
			return zero, invalidManagedPostgresAdoptionAdmission()
		}
	}
	marker, markerGuards, err := compiler.queue.ReadAcceptedTaskReplay(ctx, task, revision)
	if err != nil {
		return zero, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	if marker.Locator.Method != http.MethodPost || marker.Locator.Route != change.ManagedPostgresAdoptionApplyRoute ||
		marker.Locator.ScopeKind != idempotency.IdempotencyScopeProject || marker.Locator.ScopeID != target.ProjectID {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	runtime, manifest, err := plan.Runtime(volumeRoot)
	clear(manifest)
	if err != nil {
		return zero, err
	}
	primary, proxy, err := compileManagedPostgresAdoptionDelivery(approved, volumeRoot)
	if err != nil {
		return zero, err
	}
	projection := environmentprojection.CloneEnvironmentComposeProjection(baseline.projection)
	clear(projection.ComposeArtifact)
	projection.RevisionID, projection.RenderGeneration = task.Task.ID, runtime.RenderGeneration
	projection.ComposeArtifact, projection.BackingRuntime = primary, nil
	if len(projection.Volumes) > 1 {
		var artifact agentpb.ComposeArtifact
		defer func() { clear(artifact.CanonicalYaml) }()
		if proto.Unmarshal(primary, &artifact) != nil || environmentprojection.ValidateManagedPostgresVolumeProjection(
			projection, &artifact, runtime.PrimaryServiceID, target.DataVolumeID, target.DataVolumeKey, false,
		) != nil {
			clear(primary)
			clear(proxy)
			return zero, invalidManagedPostgresAdoptionAdmission()
		}
	}
	desired := environmentprojection.CloneEnvironmentDesiredInput(baseline.desired.Record)
	desired.RevisionID, desired.RenderGeneration = projection.RevisionID, projection.RenderGeneration
	owned := environmentprojection.CloneEnvironmentOwnedIdentities(baseline.owned)
	owned.RevisionID, owned.RenderGeneration = projection.RevisionID, projection.RenderGeneration
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(projection)
	if err != nil {
		clear(primary)
		clear(proxy)
		return zero, err
	}
	publication, err := desiredauthoring.PrepareValues(
		desired,
		&projection,
		owned,
		marker,
		baseline.desired.Record.RevisionID,
		baseline.desired.Revision,
		baseline.environmentRevision,
		dependency,
	)
	if err != nil {
		clear(primary)
		clear(proxy)
		return zero, err
	}
	return backingrecords.ManagedPostgresAdoptionPublication{Projection: projection, ProxyArtifact: proxy,
		Desired: workqueue.Change{
			Conditions: append(publication.Conditions, markerGuards...),
			Mutations:  publication.Mutations,
		}}, nil
}

func matchesManagedPostgresAdoptionBaseline(
	baseline instanceRestoreDesiredBaseline,
	prior change.DirectPredecessor,
) bool {
	projection, target := baseline.projection, prior.Target
	if projection.RenderGeneration != target.RenderGeneration || projection.ManagedPostgresProvision != nil ||
		baseline.volumeDir != prior.AuthorizedVolumeDirectory ||
		!bytes.Equal(baseline.desired.Record.Input.NormalizedCompose, projection.NormalizedCompose) ||
		len(projection.DesiredServices) != 1 || !managedAdoptionVolumeOwnershipMatches(projection, baseline.owned) {
		return false
	}
	data, ok := selectInstanceRestoreDataMount(projection, target.ServiceID, target.DataVolumeID)
	if !ok || projection.Volumes[data.volume].Key != target.DataVolumeKey {
		return false
	}
	service := projection.DesiredServices[0]
	return service.Desired.ID == target.ServiceID && service.Desired.Adapter == "postgres" &&
		service.Desired.AdapterVersion == "16" &&
		service.Desired.Restart == "unless-stopped" &&
		service.BackingNetworkID == prior.ConsumerNetworkID &&
		!slices.ContainsFunc(
			projection.VolumeMounts,
			func(mount environmentprojection.EnvironmentServiceVolumeMount) bool {
				return mount.Target != target.Engine.DataPath() && !mount.ReadOnly
			},
		)
}
