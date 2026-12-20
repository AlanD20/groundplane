package backingservices

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type instanceRestoreDesiredStore interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error)
}

type InstanceRestoreDesiredCompiler struct {
	store instanceRestoreDesiredStore
	queue *workqueue.Repository
}

// BackingPostgresRuntimeChangeApplyRoute identifies the protected operator action.
const BackingPostgresRuntimeChangeApplyRoute = change.PostgresRuntimeChangeApplyRoute

func NewInstanceRestoreDesiredCompiler(
	store instanceRestoreDesiredStore,
	queue *workqueue.Repository,
) (*InstanceRestoreDesiredCompiler, error) {
	if store == nil || queue == nil {
		return nil, errs.New(
			errs.KindInternal,
			"Backing Service restore publication compiler dependencies are required",
		)
	}
	return &InstanceRestoreDesiredCompiler{store: store, queue: queue}, nil
}

// Compile prepares the ordinary desired Blueprint records from the original
// protected request and exact reviewed runtime at one native read revision.
// The terminal owner compares that head to the originally approved head again
// and joins this fragment to verified serving and attempt completion.
func (compiler *InstanceRestoreDesiredCompiler) Compile(
	ctx context.Context,
	view workqueue.ResumeView,
	plan change.Plan,
	runtime *agentpb.BackingInstanceRuntime,
	managed *change.ManagedEndpointAuthority,
) (environmentprojection.EnvironmentComposeProjection, workqueue.Change, error) {
	var zero environmentprojection.EnvironmentComposeProjection
	if compiler == nil || ctx == nil || !view.ActiveAttempt || !view.CanSettleResult() || view.Work.ReadRevision <= 0 ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		(plan.Mode != change.Direct && plan.Mode != change.Managed) || (plan.Mode == change.Managed) != (managed != nil) {
		return zero, workqueue.Change{}, invalidInstanceRestoreReview()
	}
	task, revision := view.Work.Task, view.Work.ReadRevision
	var route string
	switch plan.Operation {
	case change.RestoreInstance:
		if task.Task.Action == workexecution.ActionRestore {
			route = BackingInstanceRestoreApplyRoute
		}
	case change.ReplaceWithDatabase:
		if task.Task.Action == workexecution.ActionRestore &&
			backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) {
			route = change.DatabaseReplacementApplyRoute
		}
	case change.ChangeRuntime:
		if task.Task.Action == workexecution.ActionUpdate &&
			backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) {
			route = BackingPostgresRuntimeChangeApplyRoute
		}
	}
	if route == "" || task.Task.TargetID != plan.BackingProject ||
		task.Task.Scope != (workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment}) {
		return zero, workqueue.Change{}, invalidInstanceRestoreReview()
	}
	approved, err := plan.Reference()
	if err != nil || approved != task.Task.Intent || approved != view.Attempt.Attempt.Input {
		return zero, workqueue.Change{}, invalidInstanceRestoreReview()
	}
	if managed == nil {
		encoded, candidate, err := executionplan.CaptureBackingInstanceRuntime(plan.CandidateInput.ID, plan, runtime)
		clear(encoded)
		if err != nil || candidate != plan.CandidateInput {
			return zero, workqueue.Change{}, invalidInstanceRestoreReview()
		}
	} else {
		reference, err := managed.Reference(plan)
		if err != nil {
			return zero, workqueue.Change{}, err
		}
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime)
		if err != nil {
			return zero, workqueue.Change{}, err
		}
		defer clear(raw)
		if _, err := executionplan.OpenManagedPostgresPreparation(plan, *managed, reference, view.Attempt.Attempt.Executor.HostID, raw); err != nil {
			return zero, workqueue.Change{}, err
		}
	}
	marker, markerGuards, err := compiler.queue.ReadAcceptedTaskReplay(ctx, task, revision)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	if marker.Locator.Method != http.MethodPost || marker.Locator.Route != route ||
		marker.Locator.ScopeKind != idempotency.IdempotencyScopeProject || marker.Locator.ScopeID != plan.BackingProject {
		return zero, workqueue.Change{}, invalidInstanceRestoreReview()
	}
	baseline, err := compiler.readInstanceRestoreDesiredBaseline(ctx, plan, revision)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	if runtime.GetRenderGeneration() != baseline.desired.Record.RenderGeneration+1 ||
		runtime.GetCompose().GetAuthorizedVolumeDir() != baseline.volumeDir {
		return zero, workqueue.Change{}, invalidInstanceRestoreReview()
	}
	compiled, desired, err := compileInstanceRestoreProjection(
		baseline.projection,
		baseline.desired.Record,
		task.Task.ID,
		plan,
		runtime,
		managed,
	)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	owned := environmentprojection.CloneEnvironmentOwnedIdentities(baseline.owned)
	data, ok := selectInstanceRestoreDataMount(baseline.projection, plan.Service, plan.PriorVolume)
	if !ok {
		return zero, workqueue.Change{}, invalidInstanceRestoreReview()
	}
	priorVolume := baseline.projection.Volumes[data.volume]
	nextVolumeIndex := slices.IndexFunc(
		compiled.Volumes,
		func(identity environmentprojection.EnvironmentVolumeIdentity) bool {
			return identity.ID == plan.CandidateVolume
		},
	)
	if nextVolumeIndex < 0 {
		return zero, workqueue.Change{}, invalidInstanceRestoreReview()
	}
	nextVolume := compiled.Volumes[nextVolumeIndex]
	ownedData := slices.IndexFunc(owned.Volumes, func(identity environmentprojection.OwnedIdentity) bool {
		return identity.ID == priorVolume.ID && identity.Name == priorVolume.Key
	})
	if ownedData < 0 || !instanceRestoreOwnedVolumesMatch(baseline.projection.Volumes, owned.Volumes) {
		return zero, workqueue.Change{}, invalidInstanceRestoreReview()
	}
	owned.RevisionID, owned.RenderGeneration = task.Task.ID, runtime.GetRenderGeneration()
	owned.Volumes[ownedData].ID = nextVolume.ID
	owned.Volumes[ownedData].Name = nextVolume.Key
	owned.Volumes[ownedData].BirthRevisionID = task.Task.ID
	slices.SortFunc(owned.Volumes, func(left, right environmentprojection.OwnedIdentity) int {
		return strings.Compare(left.Name, right.Name)
	})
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
	return compiled, workqueue.Change{
		Conditions: append(publication.Conditions, markerGuards...),
		Mutations:  publication.Mutations,
	}, nil
}

func instanceRestoreOwnedVolumesMatch(volumes []environmentprojection.EnvironmentVolumeIdentity,
	owned []environmentprojection.OwnedIdentity,
) bool {
	if len(volumes) != len(owned) {
		return false
	}
	for _, volume := range volumes {
		if !slices.ContainsFunc(owned, func(identity environmentprojection.OwnedIdentity) bool {
			return identity.ID == volume.ID && identity.Name == volume.Key && identity.Slug == volume.Slug
		}) {
			return false
		}
	}
	return true
}

type instanceRestoreDesiredBaseline struct {
	desired             keyvalue.Versioned[environmentprojection.EnvironmentDesiredInput]
	projection          environmentprojection.EnvironmentComposeProjection
	owned               environmentprojection.EnvironmentOwnedIdentities
	environmentRevision int64
	volumeDir           string
}

type instanceRestoreDataMount struct {
	volume       int
	serviceMount int
	target       string
}

// selectInstanceRestoreDataMount joins the writable engine target to the
// logical Volume in both representations of the acknowledged Blueprint.
func selectInstanceRestoreDataMount(
	previous environmentprojection.EnvironmentComposeProjection,
	serviceID, priorVolumeID string,
) (instanceRestoreDataMount, bool) {
	var zero instanceRestoreDataMount
	if len(previous.DesiredServices) != 1 {
		return zero, false
	}
	service := previous.DesiredServices[0].Desired
	dataPath := change.DatabaseEngine(service.Adapter).DataPath()
	if service.ID != serviceID || dataPath == "" {
		return zero, false
	}
	mountIndex := slices.IndexFunc(
		previous.VolumeMounts,
		func(mount environmentprojection.EnvironmentServiceVolumeMount) bool {
			return mount.ServiceID == serviceID && mount.Target == dataPath && !mount.ReadOnly
		},
	)
	if mountIndex < 0 {
		return zero, false
	}
	volumeID := previous.VolumeMounts[mountIndex].VolumeID
	if volumeID == "" || priorVolumeID != "" && priorVolumeID != volumeID {
		return zero, false
	}
	volumeIndex := slices.IndexFunc(
		previous.Volumes,
		func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == volumeID
		},
	)
	serviceMountIndex := slices.IndexFunc(service.Mounts, func(mount core.Mount) bool {
		return mount.Volume == volumeID && mount.File == "" && mount.Mount == dataPath && !mount.RO
	})
	if volumeIndex < 0 || serviceMountIndex < 0 {
		return zero, false
	}
	return instanceRestoreDataMount{volume: volumeIndex, serviceMount: serviceMountIndex, target: dataPath}, true
}

func (compiler *InstanceRestoreDesiredCompiler) readInstanceRestoreDesiredBaseline(
	ctx context.Context,
	plan change.Plan,
	revision int64,
) (instanceRestoreDesiredBaseline, error) {
	var zero instanceRestoreDesiredBaseline
	desired, found, err := blueprints.ReadCurrentDesiredInput(ctx, compiler.store, plan.Environment, revision)
	if err != nil {
		return zero, err
	}
	if !found || desired.ReadRevision != revision || desired.Revision <= 0 {
		return zero, invalidInstanceRestoreReview()
	}
	projection, found, err := blueprints.ReadCurrentProjection(ctx, compiler.store, plan.Environment, revision)
	if err != nil {
		return zero, err
	}
	if !found || projection.ReadRevision != revision || projection.Revision != desired.Revision ||
		projection.Record.RevisionID != desired.Record.RevisionID || projection.Record.RenderGeneration != desired.Record.RenderGeneration {
		return zero, invalidInstanceRestoreReview()
	}
	owned, found, err := blueprints.ReadCurrentOwnedIdentities(ctx, compiler.store, plan.Environment, revision)
	if err != nil {
		return zero, err
	}
	if !found || owned.ReadRevision != revision || owned.Revision != desired.Revision ||
		owned.Record.RevisionID != desired.Record.RevisionID || owned.Record.RenderGeneration != desired.Record.RenderGeneration {
		return zero, invalidInstanceRestoreReview()
	}
	key := hierarchy.EnvironmentKey(plan.Environment)
	read, err := compiler.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 || read.Values[0] == nil ||
		read.Values[0].Key != key {
		return zero, invalidInstanceRestoreReview()
	}
	defer keyvalue.ClearValues(read.Values)
	environment, err := hierarchy.DecodeEnvironment(read.Values[0].Value)
	if err != nil || environment.ID != plan.Environment || environment.ProjectID != plan.BackingProject ||
		environment.DeletionTaskID != "" {
		return zero, invalidInstanceRestoreReview()
	}
	return instanceRestoreDesiredBaseline{desired: desired, projection: projection.Record, owned: owned.Record,
		environmentRevision: read.Values[0].ModRevision, volumeDir: environment.VolumeDir}, nil
}

func compileInstanceRestoreProjection(
	previous environmentprojection.EnvironmentComposeProjection,
	baseline environmentprojection.EnvironmentDesiredInput,
	taskID string,
	plan change.Plan,
	runtime *agentpb.BackingInstanceRuntime,
	managed *change.ManagedEndpointAuthority,
) (environmentprojection.EnvironmentComposeProjection, environmentprojection.EnvironmentDesiredInput, error) {
	var zero environmentprojection.EnvironmentComposeProjection
	var noDesired environmentprojection.EnvironmentDesiredInput
	artifact := runtime.GetCompose()
	additionalVolumesSupported := (plan.Operation == change.RestoreInstance || plan.Operation == change.ChangeRuntime ||
		plan.Operation == change.ReplaceWithDatabase) &&
		backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference())
	if len(previous.DesiredServices) != 1 || len(artifact.GetServices()) != 1 ||
		!additionalVolumesSupported &&
			(len(previous.Volumes) != 1 || len(previous.VolumeMounts) != 1 || len(artifact.GetVolumes()) != 1) {
		return zero, noDesired, invalidInstanceRestoreReview()
	}
	data, ok := selectInstanceRestoreDataMount(previous, plan.Service, plan.PriorVolume)
	if !ok {
		return zero, noDesired, invalidInstanceRestoreReview()
	}
	service, volume := previous.DesiredServices[0], previous.Volumes[data.volume]
	if (plan.Operation == change.ChangeRuntime || plan.Operation == change.ReplaceWithDatabase) &&
		(service.Desired.Adapter != "postgres" || service.Desired.AdapterVersion != "16") {
		return zero, noDesired, invalidInstanceRestoreReview()
	}
	workload := artifact.GetServices()[0]
	candidateKey := managedBackingVolumeKey(plan.CandidateVolume)
	candidateDockerName := "gp_vol_" + strings.ToLower(plan.CandidateVolume)
	nextVolumeIndex := slices.IndexFunc(artifact.GetVolumes(), func(candidate *agentpb.ComposeVolume) bool {
		return candidate.GetVolumeId() == plan.CandidateVolume && candidate.GetComposeName() == candidateKey &&
			candidate.GetDockerName() == candidateDockerName
	})
	if nextVolumeIndex < 0 || candidateKey == volume.Key || plan.CandidateVolume == volume.ID {
		return zero, noDesired, invalidInstanceRestoreReview()
	}
	nextVolume := artifact.GetVolumes()[nextVolumeIndex]
	physicalID, physicalName := plan.Service, "instance-"+nextVolume.GetComposeName()
	if managed != nil {
		expected, err := ManagedPostgresCandidateIdentity(plan.ID)
		if err != nil || managed.CandidateServiceID != expected.ID || service.Desired.Adapter != "postgres" ||
			service.Desired.AdapterVersion != "16" || managed.ConsumerNetwork.ID != service.BackingNetworkID {
			return zero, noDesired, invalidInstanceRestoreReview()
		}
		physicalID, physicalName = managed.CandidateServiceID, managed.CandidateComposeName
	}
	if !backingcatalog.ValidImage(
		service.Desired.Adapter,
		service.Desired.AdapterVersion,
		runtime.GetImageReference(),
	) ||
		service.BackingNetworkID == "" ||
		!additionalVolumesSupported && len(service.Desired.Mounts) != 1 ||
		workload.GetServiceId() != physicalID ||
		workload.GetComposeName() != physicalName {
		return zero, noDesired, invalidInstanceRestoreReview()
	}
	var additionalVolumes []executionplan.BackingPostgresVolumeMount
	if additionalVolumesSupported {
		var err error
		additionalVolumes, err = executionplan.BackingPostgresAdditionalVolumes(
			artifact,
			workload,
			plan.CandidateVolume,
		)
		if err != nil {
			return zero, noDesired, err
		}
		if !validInstanceRestoreAdditionalVolumes(previous, plan, volume.ID, additionalVolumes) {
			return zero, noDesired, invalidInstanceRestoreReview()
		}
	}
	settings, normalized, err := compileInstanceRestoreSettings(
		baseline.Input.NormalizedCompose,
		artifact.GetCanonicalYaml(),
		service.Desired,
		workload.GetComposeName(),
		runtime.GetImageReference(),
		volume.Key,
		nextVolume.GetComposeName(),
		plan.CandidateVolume,
		data.target,
		data.serviceMount,
		additionalVolumes,
		managed != nil,
		plan.Operation,
	)
	if err != nil {
		return zero, noDesired, err
	}
	compiled := environmentprojection.CloneEnvironmentComposeProjection(previous)
	compiled.RevisionID, compiled.RenderGeneration = taskID, runtime.GetRenderGeneration()
	compiled.DesiredServices[0].Desired = settings
	compiled.Volumes[data.volume].ID, compiled.Volumes[data.volume].Key = nextVolume.GetVolumeId(), nextVolume.GetComposeName()
	slices.SortFunc(compiled.Volumes, func(left, right environmentprojection.EnvironmentVolumeIdentity) int {
		return strings.Compare(left.Key, right.Key)
	})
	compiled.VolumeMounts = []environmentprojection.EnvironmentServiceVolumeMount{{
		ServiceID: plan.Service, VolumeID: nextVolume.GetVolumeId(), Target: data.target,
	}}
	for _, extra := range additionalVolumes {
		compiled.VolumeMounts = append(compiled.VolumeMounts, environmentprojection.EnvironmentServiceVolumeMount{
			ServiceID: plan.Service, VolumeID: extra.VolumeID, Target: extra.Target, ReadOnly: extra.ReadOnly,
		})
	}
	slices.SortFunc(compiled.VolumeMounts, func(left, right environmentprojection.EnvironmentServiceVolumeMount) int {
		return strings.Compare(left.Target, right.Target)
	})
	compiled.BackingRuntime = nil
	compiled.ManagedPostgresProvision = nil
	compiled.NormalizedCompose = normalized
	compiled.ComposeArtifact, err = (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		return zero, noDesired, errs.Wrap(errs.KindInternal, err)
	}
	desired := environmentprojection.CloneEnvironmentDesiredInput(baseline)
	desired.RevisionID, desired.RenderGeneration = taskID, runtime.GetRenderGeneration()
	desired.Input.NormalizedCompose = normalized
	return compiled, desired, nil
}

func validInstanceRestoreAdditionalVolumes(
	previous environmentprojection.EnvironmentComposeProjection,
	plan change.Plan,
	priorDataID string,
	additional []executionplan.BackingPostgresVolumeMount,
) bool {
	scoped := plan.Operation == change.ReplaceWithDatabase
	if scoped && len(previous.VolumeMounts) != 1+len(additional) {
		return false
	}
	for _, mount := range additional {
		if mount.VolumeID == priorDataID ||
			!slices.ContainsFunc(previous.Volumes, func(identity environmentprojection.EnvironmentVolumeIdentity) bool {
				return identity.ID == mount.VolumeID && identity.Key == mount.Volume.GetComposeName()
			}) {
			return false
		}
		if slices.ContainsFunc(
			previous.VolumeMounts,
			func(prior environmentprojection.EnvironmentServiceVolumeMount) bool {
				return prior.VolumeID == mount.VolumeID && (!prior.ReadOnly || !mount.ReadOnly)
			},
		) {
			return false
		}
		if scoped &&
			(!mount.ReadOnly || !slices.Contains(previous.VolumeMounts, environmentprojection.EnvironmentServiceVolumeMount{
				ServiceID: plan.Service, VolumeID: mount.VolumeID, Target: mount.Target, ReadOnly: true,
			})) {
			return false
		}
	}
	return true
}
