package backingchange

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PrepareManagedPostgresInstanceInputs seals one historical restore candidate
// together with the installed stable endpoint from the selected owner view.
// The caller obtains both approvals from protected review and joins the
// returned change with native work, locks, and Plan publication.
func PrepareManagedPostgresInstanceInputs(
	ctx context.Context,
	backings *backingservices.Repository,
	item workexecution.Item,
	selected backupplanning.InstanceRestoreSelection,
	prepared executionplan.ManagedPostgresPreparation,
	approvedEndpoint workexecution.Input,
	priorAbsence []byte,
) (workqueue.Change, error) {
	plan, authority := prepared.Plan, prepared.Authority
	owner := selected.Owner
	if backings == nil || keyvalue.ValidateContext(ctx) != nil || item.Validate() != nil ||
		item.Placement.HostID == "" || item.Placement.HostID != authority.HostID || prepared.AuthorityInput != approvedEndpoint ||
		owner.Adapter != "postgres" || owner.AdapterVersion != "16" || plan.Validate() != nil ||
		plan.Mode != change.Managed || plan.Operation != change.RestoreInstance || plan.Maintenance ||
		owner.ProjectID != plan.BackingProject || owner.EnvironmentID != plan.Environment || owner.ServiceID != plan.Service ||
		selected.Point.Record.ID != plan.RecoveryPoint || selected.Point.Revision != selected.Artifact.GetPointModRevision() {
		return workqueue.Change{}, invalidManagedPostgresInstanceInputs()
	}
	endpoint, err := PrepareManagedEndpointPublication(item, plan, authority, approvedEndpoint)
	if err != nil {
		return workqueue.Change{}, err
	}
	installed, err := backings.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return workqueue.Change{}, err
	}
	prior, err := captureManagedPostgresInstanceRestorePrior(plan, authority, owner, installed, priorAbsence)
	if err != nil {
		return workqueue.Change{}, err
	}
	artifact, reference, err := executionplan.CaptureBackupInstanceRestoreArtifact(
		plan.RestoreArtifact.ID,
		selected.Artifact,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(artifact)
	if reference != *plan.RestoreArtifact {
		return workqueue.Change{}, invalidManagedPostgresInstanceInputs()
	}
	inputs := InstanceInputs{
		Artifact:     artifact,
		Runtime:      prepared.RuntimeInput,
		PriorRuntime: prior,
		PriorAbsence: priorAbsence,
		Access:       selected.Consumers,
	}
	runtime, err := openManagedPostgresInstanceInputs(plan, authority, approvedEndpoint, item.Placement.HostID, inputs)
	if err != nil {
		return workqueue.Change{}, err
	}
	if runtime.GetCompose().GetAuthorizedVolumeDir() != owner.Environment.VolumeDir {
		return workqueue.Change{}, invalidManagedPostgresInstanceInputs()
	}
	raw, err := json.Marshal(inputs)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := InstanceInputsKey(item.ID)
	changeSet, err := workqueue.JoinChanges(
		endpoint,
		workqueue.Change{Conditions: selected.Conditions},
		workqueue.Change{
			Conditions: installed.Conditions,
		},
		workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
	)
	if err == nil {
		err = backupruntime.ValidateBackupRuntimeTransactionBounds(changeSet.Conditions, changeSet.Mutations)
	}
	if err != nil {
		clear(raw)
		return workqueue.Change{}, err
	}
	return changeSet, nil
}

func captureManagedPostgresInstancePredecessor(plan change.Plan, authority change.ManagedEndpointAuthority,
	owner backingservices.BackupOwner, installed backingservices.ManagedPostgresInstallationSnapshot,
) ([]byte, error) {
	if plan.PriorRuntime == nil || *plan.PriorRuntime != installed.Reference ||
		!matchesManagedPostgresInstancePredecessorScope(plan, authority, owner, installed) {
		return nil, invalidManagedPostgresInstanceInputs()
	}
	return executionplan.CaptureManagedPostgresPredecessor(plan, authority, installed.Installation.Topology)
}

func matchesManagedPostgresInstancePredecessorScope(plan change.Plan, authority change.ManagedEndpointAuthority,
	owner backingservices.BackupOwner, installed backingservices.ManagedPostgresInstallationSnapshot,
) bool {
	serviceID, releaseID, err := change.ManagedPostgresCandidateIDs(plan.ID)
	return err == nil && installed.ReadRevision == owner.ReadRevision && authority.CandidateServiceID == serviceID &&
		authority.Transition.After.ReleaseID == releaseID &&
		!slices.ContainsFunc(owner.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == plan.CandidateVolume ||
				strings.EqualFold(volume.Key, "db-"+strings.ToLower(plan.CandidateVolume))
		})
}

func captureManagedPostgresInstanceRestorePrior(
	plan change.Plan,
	authority change.ManagedEndpointAuthority,
	owner backingservices.BackupOwner,
	installed backingservices.ManagedPostgresInstallationSnapshot,
	priorAbsence []byte,
) ([]byte, error) {
	if plan.PriorAbsence == nil && len(priorAbsence) == 0 {
		return captureManagedPostgresInstancePredecessor(plan, authority, owner, installed)
	}
	proof, err := executionplan.OpenManagedPostgresPredecessorAbsenceFromVolumeDirectory(priorAbsence, plan, authority,
		owner.Environment.VolumeDir)
	if err != nil || !matchesManagedPostgresInstancePredecessorScope(plan, authority, owner, installed) ||
		proof.Installation != installed.Reference || proof.Topology != installed.Installation.Topology ||
		!matchesManagedPostgresAdoptionHolder(proof.AdoptionHolder, installed.AdoptionHolder) ||
		!owner.OwnsRetainedVolume(proof.Topology.Primary.DataVolumeID, proof.Topology.Primary.DataVolumeKey) ||
		len(owner.Volumes) != len(proof.AdditionalVolumes)+1 {
		return nil, invalidManagedPostgresInstanceInputs()
	}
	for _, volume := range proof.AdditionalVolumes {
		if !owner.OwnsRetainedVolume(volume.ID, volume.Key) {
			return nil, invalidManagedPostgresInstanceInputs()
		}
	}
	return nil, nil
}

func matchesManagedPostgresAdoptionHolder(left, right *change.ManagedPostgresAdoptionHolder) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

func openManagedPostgresInstanceInputs(
	plan change.Plan,
	authority change.ManagedEndpointAuthority,
	approved workexecution.Input,
	hostID string,
	inputs InstanceInputs,
) (*agentpb.BackingInstanceRuntime, error) {
	if plan.Operation == change.ReplaceWithDatabase {
		return openManagedDatabaseReplacementInputs(plan, authority, approved, hostID, inputs)
	}
	if plan.RestoreArtifact == nil || inputs.ReplacementCatalog != nil {
		return nil, invalidManagedPostgresInstanceInputs()
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(plan, authority, approved, hostID, inputs.Runtime)
	if err != nil {
		return nil, err
	}
	artifact := runtime.GetCompose()
	prior, err := executionplan.OpenManagedPostgresRestorePrior(
		inputs.PriorRuntime,
		inputs.PriorAbsence,
		plan,
		authority,
		artifact.GetAuthorizedVolumeDir(),
	)
	if err != nil {
		return nil, err
	}
	if prior.Absence != nil {
		extras, err := executionplan.BackingPostgresAdditionalVolumes(
			artifact,
			artifact.GetServices()[0],
			plan.CandidateVolume,
		)
		if err != nil {
			return nil, err
		}
		for _, extra := range extras {
			if !prior.Absence.OwnsAdditionalVolume(
				change.RetainedPredecessorVolume{ID: extra.VolumeID, Key: extra.Volume.GetComposeName()},
			) {
				return nil, invalidManagedPostgresInstanceInputs()
			}
		}
	}
	source, err := executionplan.OpenBackupInstanceRestoreArtifact(inputs.Artifact, *plan.RestoreArtifact)
	if err != nil {
		return nil, err
	}
	access, err := InstanceConsumerReference(plan.Consumers.ID, inputs.Access)
	if err != nil || access != plan.Consumers || source.GetBackingProjectId() != plan.BackingProject ||
		source.GetEnvironmentId() != plan.Environment || source.GetBackingServiceId() != plan.Service || source.GetPointId() != plan.RecoveryPoint ||
		source.GetArchive().
			GetFormat() !=
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 {
		return nil, invalidManagedPostgresInstanceInputs()
	}
	return runtime, nil
}

// ReadManagedPostgresInstanceInputs reopens only the exact co-published
// inputs for the current assigned Agent. The returned guard set is read-only
// and must be joined with a separately granted native effect for any delivery.
func (repository *Repository) ReadManagedPostgresInstanceInputs(ctx context.Context, ref AttemptRef, revision int64) (
	InstanceInputs, []keyvalue.Condition, error,
) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return InstanceInputs{}, nil, err
	}
	return repository.readManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
}

func (repository *Repository) readManagedPostgresInstanceInputs(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	InstanceInputs, []keyvalue.Condition, error,
) {
	if loaded.state.Plan.Mode != change.Managed || !loaded.view.CurrentExecutor || !loaded.view.ActiveAttempt {
		return InstanceInputs{}, nil, invalidManagedPostgresInstanceInputs()
	}
	return repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
}

// This immutable read confers no execution authority. Callers must already
// have accounted for the exact active attempt or its terminal publication.
func (repository *Repository) readSealedManagedPostgresInstanceInputs(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	InstanceInputs, []keyvalue.Condition, error,
) {
	authority, approved, endpointGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return InstanceInputs{}, nil, err
	}
	return repository.readManagedPostgresInstanceInputRow(
		ctx,
		ref,
		revision,
		loaded,
		authority,
		approved,
		endpointGuard,
	)
}

func (repository *Repository) readManagedPostgresInstanceInputRow(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	authority change.ManagedEndpointAuthority,
	approved workexecution.Input,
	endpointGuard keyvalue.Condition,
) (InstanceInputs, []keyvalue.Condition, error) {
	key := InstanceInputsKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return InstanceInputs{}, nil, err
	}
	defer keyvalue.ClearValues(values)
	row := values[0]
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision != endpointGuard.ModRevision {
		return InstanceInputs{}, nil, invalidManagedPostgresInstanceInputs()
	}
	var inputs InstanceInputs
	err = json.Unmarshal(row.Value, &inputs)
	if err == nil {
		err = validateManagedPostgresInstanceInputRow(
			loaded.state.Plan,
			authority,
			approved,
			ref.Executor.HostID,
			inputs,
			row.Value,
		)
	}
	if err != nil {
		clear(inputs.Artifact)
		clear(inputs.Runtime)
		clear(inputs.PriorRuntime)
		clear(inputs.PriorAbsence)
		return InstanceInputs{}, nil, invalidManagedPostgresInstanceInputs()
	}
	return inputs, []keyvalue.Condition{endpointGuard, {Key: key, ModRevision: row.ModRevision}}, nil
}

func validateManagedPostgresInstanceInputRow(
	plan change.Plan,
	authority change.ManagedEndpointAuthority,
	approved workexecution.Input,
	hostID string,
	inputs InstanceInputs,
	raw []byte,
) error {
	canonical, err := json.Marshal(inputs)
	defer clear(canonical)
	if err != nil || !bytes.Equal(canonical, raw) {
		return invalidManagedPostgresInstanceInputs()
	}
	_, err = openManagedPostgresInstanceInputs(plan, authority, approved, hostID, inputs)
	return err
}

func invalidManagedPostgresInstanceInputs() error {
	return conflict(
		"Managed PostgreSQL restore inputs differ from the approved recovery point, installed endpoint, or isolated candidate",
	)
}
