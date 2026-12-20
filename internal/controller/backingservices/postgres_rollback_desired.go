package backingservices

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// CompileRollback prepares the ordinary Blueprint publication for the exact
// retained desired state. The aggregate projection advances under the rollback
// Task. Its Compose artifact remains the exact bytes selected for the physical
// original, whose serving authority is published by the runtime owner.
func (compiler *InstanceRestoreDesiredCompiler) CompileRollback(ctx context.Context, view workqueue.ResumeView,
	source backingchange.PostgresRollbackSource,
) (environmentprojection.EnvironmentComposeProjection, workqueue.Change, error) {
	var zero environmentprojection.EnvironmentComposeProjection
	forward, task, revision := source.Forward, view.Work.Task, view.Work.ReadRevision
	if compiler == nil || ctx == nil || !view.ActiveAttempt || !view.CanSettleResult() || revision <= 0 ||
		source.ReadRevision != revision || view.Work.Item.Item.Operation != workexecution.BackingChange ||
		view.Work.Item.Item.TargetID != forward.Service || source.Plan.Mode != change.Direct ||
		forward.Mode != change.Direct || !change.IsPostgresRollbackSourceOperation(forward.Operation) || task.Task.Action != workexecution.ActionRollback ||
		task.Task.TargetID != forward.BackingProject || task.Task.Scope != (workexecution.Scope{
		ProjectID: forward.BackingProject, EnvironmentID: forward.Environment,
	}) || source.Plan.ValidateForward(forward, source.Cutover) != nil {
		return zero, workqueue.Change{}, invalidPostgresRollback()
	}
	approved, err := source.Plan.Reference()
	if err != nil || approved != task.Task.Intent || approved != view.Attempt.Attempt.Input ||
		source.OriginalRuntime.HostID != view.Attempt.Attempt.Executor.HostID {
		return zero, workqueue.Change{}, invalidPostgresRollback()
	}
	marker, markerGuards, err := compiler.queue.ReadAcceptedTaskReplay(ctx, task, revision)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	if marker.Locator.Method != http.MethodPost || marker.Locator.Route != PostgresRollbackApplyRoute ||
		marker.Locator.ScopeKind != idempotency.IdempotencyScopeProject || marker.Locator.ScopeID != forward.BackingProject {
		return zero, workqueue.Change{}, invalidPostgresRollback()
	}
	baseline, err := compiler.readInstanceRestoreDesiredBaseline(ctx, forward, revision)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	if baseline.desired.Record.RevisionID != source.ForwardAttempt.TaskID {
		return zero, workqueue.Change{}, invalidPostgresRollback()
	}
	if err := validatePostgresRollbackRetainedArtifact(source, baseline.volumeDir); err != nil {
		return zero, workqueue.Change{}, err
	}
	historical, historicalGuards, err := compiler.readPostgresRollbackDesired(
		ctx,
		source.OriginalDesired,
		source.Conditions,
		revision,
	)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	compiled, desired, owned, err := compilePostgresRollbackDesired(baseline, historical, source, task.Task.ID)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(compiled)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	publication, err := desiredauthoring.PrepareValues(
		desired,
		&compiled,
		owned,
		marker,
		baseline.desired.Record.RevisionID,
		baseline.desired.Revision,
		baseline.environmentRevision,
		dependency,
	)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	guards := append(publication.Conditions, markerGuards...)
	guards, err = keyvalue.MergeExactGuards(guards, historicalGuards)
	if err != nil {
		keyvalue.ClearMutationValues(publication.Mutations)
		return zero, workqueue.Change{}, err
	}
	return compiled, workqueue.Change{Conditions: guards, Mutations: publication.Mutations}, nil
}

func validatePostgresRollbackRetainedArtifact(source backingchange.PostgresRollbackSource, volumeDir string) error {
	selected, prior := source.OriginalPostgres, source.OriginalRuntime
	digest := sha256.Sum256(selected.Artifact)
	if selected.EnvironmentID != source.Forward.Environment || selected.ServiceID != source.Forward.Service ||
		prior.Target.Engine != change.Postgres || prior.Target.DataVolumeID != source.Forward.PriorVolume ||
		hex.EncodeToString(digest[:]) != prior.AppliedArtifactSHA256 {
		return invalidPostgresRollback()
	}
	artifact, _, err := backingpostgresruntime.Select(selected)
	if err != nil {
		return err
	}
	if artifact.GetAuthorizedVolumeDir() != volumeDir || artifact.GetArtifactId() != prior.AppliedArtifactID {
		return invalidPostgresRollback()
	}
	return nil
}

type postgresRollbackDesired struct {
	desired    environmentprojection.EnvironmentDesiredInput
	projection environmentprojection.EnvironmentComposeProjection
	owned      environmentprojection.EnvironmentOwnedIdentities
}

func (compiler *InstanceRestoreDesiredCompiler) readPostgresRollbackDesired(ctx context.Context,
	approved environmentprojection.EnvironmentDesiredInput, sourceGuards []keyvalue.Condition, revision int64,
) (postgresRollbackDesired, []keyvalue.Condition, error) {
	var zero postgresRollbackDesired
	environment, original := approved.EnvironmentID, approved.RevisionID
	desired, found, err := blueprints.ReadDesiredInputRevision(ctx, compiler.store, environment, original, revision)
	if err != nil {
		return zero, nil, err
	}
	if !found || desired.ReadRevision != revision || desired.Revision <= 0 {
		return zero, nil, invalidPostgresRollback()
	}
	saved, savedErr := environmentprojection.EncodeEnvironmentDesiredInputStorage(desired.Record)
	reviewed, reviewedErr := environmentprojection.EncodeEnvironmentDesiredInputStorage(approved)
	defer clear(saved)
	defer clear(reviewed)
	if savedErr != nil || reviewedErr != nil || !bytes.Equal(saved, reviewed) {
		return zero, nil, invalidPostgresRollback()
	}
	owned, found, err := blueprints.ReadOwnedIdentitiesRevision(ctx, compiler.store, environment, original, revision)
	if err != nil {
		return zero, nil, err
	}
	if !found || owned.ReadRevision != revision || owned.Revision <= 0 {
		return zero, nil, invalidPostgresRollback()
	}
	key := blueprints.EnvironmentBlueprintEffectiveProjectionKey(environment, original)
	read, err := compiler.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return zero, nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 || read.Values[0] == nil ||
		read.Values[0].Key != key || read.Values[0].ModRevision <= 0 {
		return zero, nil, invalidPostgresRollback()
	}
	defer keyvalue.ClearValues(read.Values)
	projection, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(read.Values[0].Value)
	if err != nil {
		return zero, nil, err
	}
	if projection.EnvironmentID != environment || projection.RevisionID != original ||
		projection.BackingRuntime != nil ||
		projection.RenderGeneration != desired.Record.RenderGeneration ||
		owned.Record.RenderGeneration != desired.Record.RenderGeneration {
		return zero, nil, invalidPostgresRollback()
	}
	rootGuard := keyvalue.Condition{
		Key:         blueprints.EnvironmentBlueprintRootKey(environment, original),
		ModRevision: desired.Revision,
	}
	guards := []keyvalue.Condition{rootGuard,
		{Key: blueprints.EnvironmentBlueprintOwnedIdentitiesKey(environment, original), ModRevision: owned.Revision},
		{Key: key, ModRevision: read.Values[0].ModRevision}}
	if !slices.Contains(sourceGuards, rootGuard) {
		return zero, nil, invalidPostgresRollback()
	}
	return postgresRollbackDesired{desired: desired.Record, projection: projection, owned: owned.Record}, guards, nil
}

func compilePostgresRollbackDesired(
	baseline instanceRestoreDesiredBaseline,
	historical postgresRollbackDesired,
	source backingchange.PostgresRollbackSource,
	taskID string,
) (environmentprojection.EnvironmentComposeProjection, environmentprojection.EnvironmentDesiredInput, environmentprojection.EnvironmentOwnedIdentities, error) {
	var zero postgresRollbackDesired
	forward, prior := source.Forward, source.OriginalRuntime.Target
	if historical.desired.RenderGeneration >= baseline.desired.Record.RenderGeneration ||
		!bytes.Equal(historical.desired.Input.NormalizedCompose, historical.projection.NormalizedCompose) {
		return zero.projection, zero.desired, zero.owned, invalidPostgresRollback()
	}
	originalData, originalFound := selectInstanceRestoreDataMount(
		historical.projection,
		forward.Service,
		forward.PriorVolume,
	)
	currentData, currentFound := selectInstanceRestoreDataMount(
		baseline.projection,
		forward.Service,
		forward.CandidateVolume,
	)
	if !originalFound || !currentFound {
		return zero.projection, zero.desired, zero.owned, invalidPostgresRollback()
	}
	service, volume := historical.projection.DesiredServices[0], historical.projection.Volumes[originalData.volume]
	currentVolume := baseline.projection.Volumes[currentData.volume]
	if service.Desired.ID != forward.Service || service.Desired.Adapter != "postgres" ||
		service.Desired.AdapterVersion != "16" ||
		service.BackingNetworkID != source.OriginalRuntime.ConsumerNetworkID ||
		volume.ID != forward.PriorVolume ||
		volume.Key != prior.DataVolumeKey ||
		currentVolume.Slug != volume.Slug ||
		!instanceRestoreOwnedVolumesMatch(historical.projection.Volumes, historical.owned.Volumes) ||
		!instanceRestoreOwnedVolumesMatch(baseline.projection.Volumes, baseline.owned.Volumes) ||
		!samePostgresRollbackVolumeOwnership(
			historical.owned.Volumes,
			baseline.owned.Volumes,
			volume.ID,
			currentVolume.ID,
		) ||
		!samePostgresRollbackOwnedIdentities(historical.owned, baseline.owned) {
		return zero.projection, zero.desired, zero.owned, invalidPostgresRollback()
	}
	next := baseline.desired.Record.RenderGeneration + 1
	desired, err := environmentprojection.NewEnvironmentDesiredInput(
		forward.Environment,
		taskID,
		next,
		historical.desired.Input,
	)
	if err != nil {
		return zero.projection, zero.desired, zero.owned, err
	}
	compiled := environmentprojection.CloneEnvironmentComposeProjection(historical.projection)
	compiled.RevisionID, compiled.RenderGeneration = taskID, next
	compiled.ComposeArtifact, compiled.BackingRuntime = slices.Clone(source.OriginalPostgres.Artifact), nil
	owned := environmentprojection.CloneEnvironmentOwnedIdentities(historical.owned)
	owned.RevisionID, owned.RenderGeneration = taskID, next
	if err := environmentprojection.ValidateEnvironmentComposeProjection(compiled); err != nil {
		return zero.projection, zero.desired, zero.owned, err
	}
	if err := environmentprojection.ValidateEnvironmentOwnedIdentities(owned); err != nil {
		return zero.projection, zero.desired, zero.owned, err
	}
	return compiled, desired, owned, nil
}

func samePostgresRollbackVolumeOwnership(
	original, current []environmentprojection.OwnedIdentity,
	originalData, currentData string,
) bool {
	unaffected := func(all []environmentprojection.OwnedIdentity, data string) []environmentprojection.OwnedIdentity {
		return slices.DeleteFunc(slices.Clone(all), func(identity environmentprojection.OwnedIdentity) bool {
			return identity.ID == data
		})
	}
	return slices.Equal(unaffected(original, originalData), unaffected(current, currentData))
}

func samePostgresRollbackOwnedIdentities(original, current environmentprojection.EnvironmentOwnedIdentities) bool {
	current.RevisionID, current.RenderGeneration = original.RevisionID, original.RenderGeneration
	current.Volumes = original.Volumes
	originalBytes, originalErr := environmentprojection.EncodeEnvironmentOwnedIdentities(original)
	currentBytes, currentErr := environmentprojection.EncodeEnvironmentOwnedIdentities(current)
	return originalErr == nil && currentErr == nil && bytes.Equal(originalBytes, currentBytes)
}
