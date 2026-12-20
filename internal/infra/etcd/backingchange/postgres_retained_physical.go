package backingchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const postgresRetainedPhysicalKind = "backing-postgres-retained-physical"

// PostgresRetainedPhysical retains exact storage and fencing provenance
// independently of operation history. A missing-runtime census preserves the
// reviewed volume but cannot establish a cleanup-eligible filesystem identity.
type PostgresRetainedPhysical struct {
	RetiredBy              AttemptRef                                `json:"retired_by"`
	Action                 workexecution.Action                      `json:"action"`
	ForwardTaskID          string                                    `json:"forward_task_id"`
	ApprovedPlan           workexecution.Input                       `json:"approved_plan"`
	ServingProof           workexecution.Input                       `json:"serving_proof"`
	FenceProof             workexecution.Input                       `json:"fence_proof"`
	PublishedAt            time.Time                                 `json:"published_at"`
	RetainUntil            *time.Time                                `json:"retain_until,omitempty"`
	ProjectID              string                                    `json:"project_id"`
	EnvironmentID          string                                    `json:"environment_id"`
	ServiceID              string                                    `json:"service_id"`
	Volume                 change.RetainedPredecessorVolume          `json:"volume"`
	VolumeDirectory        string                                    `json:"volume_directory"`
	ServingVolumeAtCutover string                                    `json:"serving_volume_at_cutover"`
	Runtime                *change.FenceTarget                       `json:"runtime,omitempty"`
	ArtifactSHA256         string                                    `json:"artifact_sha256,omitempty"`
	Fence                  *PostgresFencePresent                     `json:"fence,omitempty"`
	Absence                *change.DirectPredecessorAbsence          `json:"absence,omitempty"`
	ManagedAbsence         *change.ManagedPostgresPredecessorAbsence `json:"managed_absence,omitempty"`
	ManagedPredecessor     *change.ManagedPostgresTopology           `json:"managed_predecessor,omitempty"`
	ReactivatedBy          *AttemptRef                               `json:"reactivated_by,omitempty"`
	ReactivationProof      *workexecution.Input                      `json:"reactivation_proof,omitempty"`
}

func PostgresRetainedPhysicalKey(environmentID, volumeID, workID string) string {
	return "/v1/runtime/backing-postgres-retained/" + environmentID + "/" + volumeID + "/" + workID
}

func (record PostgresRetainedPhysical) validate() error {
	if record.RetiredBy.validate() != nil || record.ApprovedPlan.Validate() != nil ||
		record.ServingProof.Validate() != nil ||
		record.FenceProof.Validate() != nil ||
		record.ApprovedPlan.ID != record.ServingProof.ID ||
		record.ApprovedPlan.ID != record.FenceProof.ID ||
		ids.Validate(ids.KindTask, record.ForwardTaskID) != nil ||
		ids.Validate(ids.KindService, record.ServiceID) != nil ||
		record.Volume.Validate() != nil ||
		ids.Validate(ids.KindVolume, record.ServingVolumeAtCutover) != nil ||
		record.ServingVolumeAtCutover == record.Volume.ID ||
		!backupruntime.ValidBackupRuntimeInstant(record.PublishedAt) ||
		record.RetainUntil != nil &&
			(!backupruntime.ValidBackupRuntimeInstant(*record.RetainUntil) || !record.RetainUntil.After(record.PublishedAt)) ||
		((record.Action != workexecution.ActionRestore && record.Action != workexecution.ActionUpdate) ||
			record.ForwardTaskID != record.RetiredBy.TaskID) &&
			(record.Action != workexecution.ActionRollback || record.ForwardTaskID == record.RetiredBy.TaskID) {
		return conflict("PostgreSQL retained storage differs from its exact serving transition")
	}
	suffix := "/platform/" + record.ProjectID + "/" + record.EnvironmentID
	root, found := strings.CutSuffix(record.VolumeDirectory, suffix)
	derived, err := environmentpath.Derive(root, environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
		ProjectID: record.ProjectID, EnvironmentID: record.EnvironmentID})
	if !found || err != nil || derived != record.VolumeDirectory {
		return conflict("PostgreSQL retained storage path differs from its Backing Environment")
	}
	if (record.ReactivatedBy == nil) != (record.ReactivationProof == nil) || record.ReactivatedBy != nil &&
		(record.Action != workexecution.ActionRestore && record.Action != workexecution.ActionUpdate || record.RetainUntil != nil || record.Runtime == nil ||
			record.ReactivatedBy.validate() != nil || record.ReactivatedBy.TaskID == record.RetiredBy.TaskID ||
			record.ReactivatedBy.Executor.HostID != record.RetiredBy.Executor.HostID || record.ReactivationProof.Validate() != nil) {
		return conflict("PostgreSQL retained storage reactivation lacks its exact rollback proof")
	}
	if record.Absence != nil {
		absence := record.Absence
		if record.ManagedAbsence != nil || record.Runtime != nil || record.Fence != nil ||
			record.ManagedPredecessor != nil ||
			record.ArtifactSHA256 != "" ||
			record.Action != workexecution.ActionRestore ||
			absence.Validate(root) != nil ||
			absence.RetainedVolume == nil ||
			*absence.RetainedVolume != record.Volume ||
			absence.HostID != record.RetiredBy.Executor.HostID ||
			absence.ProjectID != record.ProjectID ||
			absence.EnvironmentID != record.EnvironmentID ||
			absence.ServiceID != record.ServiceID ||
			absence.AuthorizedVolumeDirectory != record.VolumeDirectory {
			return conflict("PostgreSQL retained storage lacks its exact missing-runtime census scope")
		}
		return nil
	}
	if absence := record.ManagedAbsence; absence != nil {
		topology := absence.Topology
		if record.Runtime != nil || record.Fence != nil || record.ManagedPredecessor != nil ||
			record.ArtifactSHA256 != "" ||
			record.Action != workexecution.ActionRestore ||
			absence.Validate(root) != nil ||
			topology.HostID != record.RetiredBy.Executor.HostID ||
			topology.Primary.ProjectID != record.ProjectID ||
			topology.Primary.EnvironmentID != record.EnvironmentID ||
			topology.ServiceID != record.ServiceID ||
			topology.Primary.DataVolumeID != record.Volume.ID ||
			topology.Primary.DataVolumeKey != record.Volume.Key ||
			absence.AuthorizedVolumeDirectory != record.VolumeDirectory {
			return conflict("PostgreSQL retained storage lacks its exact Managed missing-primary census scope")
		}
		return nil
	}
	target, fence := record.Runtime, record.Fence
	physicalServiceID := record.ServiceID
	if prior := record.ManagedPredecessor; prior != nil {
		if prior.Validate() != nil || prior.ServiceID != record.ServiceID ||
			prior.HostID != record.RetiredBy.Executor.HostID || target == nil || *target != prior.Primary ||
			fence == nil || fence.Storage != prior.PrimaryStorage || prior.PrimaryArtifactSHA256 != record.ArtifactSHA256 {
			return conflict("PostgreSQL retained storage differs from its reviewed Managed predecessor")
		}
		physicalServiceID = prior.Primary.ServiceID
	}
	if target == nil || fence == nil || target.Validate() != nil || target.Engine != change.Postgres ||
		target.ProjectID != record.ProjectID || target.EnvironmentID != record.EnvironmentID || target.ServiceID != physicalServiceID ||
		target.DataVolumeID != record.Volume.ID || target.DataVolumeKey != record.Volume.Key ||
		!recordcodec.ValidSHA256(
			record.ArtifactSHA256,
		) || fence.ContainerID != target.ContainerID || !fence.StartedAt.Equal(target.StartedAt) ||
		fence.Status != "exited" || !fence.RestartDisabled || fence.ExitCode != 0 || !fence.Storage.Valid() ||
		!backupruntime.ValidBackupRuntimeInstant(
			fence.FinishedAt,
		) || !fence.FinishedAt.After(fence.StartedAt) || fence.FinishedAt.After(record.PublishedAt) {
		return conflict("PostgreSQL retained storage lacks its exact clean fence proof")
	}
	return nil
}

func postgresRetainedOwnerPublication(record PostgresRetainedPhysical) (workqueue.Change, error) {
	if err := record.validate(); err != nil {
		return workqueue.Change{}, err
	}
	key := PostgresRetainedPhysicalKey(record.EnvironmentID, record.Volume.ID, record.RetiredBy.WorkID)
	raw, err := encode(postgresRetainedPhysicalKind, record)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}, nil
}

func (repository *Repository) preparePostgresForwardRetentionOwner(ctx context.Context, ref AttemptRef, loaded snapshot,
	inputs InstanceInputs, managed *managedPostgresPublicationInputs, terminal workexecution.Attempt,
) (workqueue.Change, error) {
	plan := loaded.state.Plan
	if plan.PriorVolume == "" {
		return workqueue.Change{}, nil
	}
	var runtime *agentpb.BackingInstanceRuntime
	var prior executionplan.BackingInstancePriorProof
	if managed == nil {
		var err error
		runtime, prior, err = inputs.validate(plan, ref.Executor.HostID)
		if err != nil {
			return workqueue.Change{}, err
		}
	} else {
		runtime = managed.runtime
	}
	fenceStep := loaded.state.Cutover.Receipts[1]
	fence, _, guards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](
		ctx,
		repository,
		ref,
		loaded.view.Work.ReadRevision,
		fenceStep,
		postgresFenceReceiptKey(ref.WorkID),
		postgresFenceReceiptKind,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	record := PostgresRetainedPhysical{RetiredBy: ref, Action: workexecution.ActionRestore, ForwardTaskID: ref.TaskID,
		ApprovedPlan: terminal.Input, ServingProof: *terminal.Result, FenceProof: fenceStep.Proof, PublishedAt: *terminal.FinishedAt,
		ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service,
		VolumeDirectory: runtime.GetCompose().GetAuthorizedVolumeDir(), ServingVolumeAtCutover: plan.CandidateVolume}
	if managed != nil && managed.absence != nil {
		candidate, verified, err := repository.readSealedManagedPostgresVerifiedCandidate(
			ctx,
			ref,
			loaded.view.Work.ReadRevision,
			loaded,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
		if fence.Request.Present != nil || fence.DisabledRevision != 0 || fence.ShutdownRevision != 0 ||
			validateManagedPostgresFenceAbsence(fence.Request.Absence, *managed.absence, candidate.Observed) != nil {
			return workqueue.Change{}, conflict(
				"PostgreSQL publication cannot retain storage without the exact Managed absence fence",
			)
		}
		guards, err = keyvalue.MergeExactGuards(guards, verified.Change.Conditions)
		if err != nil {
			return workqueue.Change{}, err
		}
		record.Volume = change.RetainedPredecessorVolume{
			ID:  managed.prior.Primary.DataVolumeID,
			Key: managed.prior.Primary.DataVolumeKey,
		}
		record.ManagedAbsence = managed.absence
	} else if managed != nil && fence.Request.Present != nil && fence.Request.Absence == nil {
		record.ManagedPredecessor, record.Runtime, record.Fence = &managed.prior, &managed.prior.Primary, fence.Request.Present
		record.ArtifactSHA256 = managed.prior.PrimaryArtifactSHA256
		record.Volume = change.RetainedPredecessorVolume{
			ID:  record.Runtime.DataVolumeID,
			Key: record.Runtime.DataVolumeKey,
		}
	} else if prior.Runtime != nil && fence.Request.Present != nil && fence.Request.Absence == nil {
		record.Runtime, record.Fence, record.ArtifactSHA256 = &prior.Runtime.Target, fence.Request.Present, prior.Runtime.AppliedArtifactSHA256
		record.Volume = change.RetainedPredecessorVolume{ID: record.Runtime.DataVolumeID, Key: record.Runtime.DataVolumeKey}
	} else if prior.Absence != nil && prior.Absence.RetainedVolume != nil && fence.Request.Absence != nil && fence.Request.Present == nil {
		record.Volume = *prior.Absence.RetainedVolume
		record.Absence = prior.Absence
	} else {
		return workqueue.Change{}, conflict("PostgreSQL publication cannot retain unidentified predecessor storage")
	}
	if record.Volume.ID != plan.PriorVolume || fence.Attempt != ref {
		return workqueue.Change{}, conflict("PostgreSQL retained storage differs from the original reviewed volume")
	}
	publication, err := postgresRetainedOwnerPublication(record)
	publication.Conditions = append(publication.Conditions, guards...)
	return publication, err
}

func (repository *Repository) preparePostgresRollbackRetentionOwner(ctx context.Context, ref AttemptRef,
	loaded postgresRollbackSnapshot, terminal workexecution.Attempt,
) (workqueue.Change, error) {
	var zero workqueue.Change
	source, revision := loaded.source, loaded.view.Work.ReadRevision
	plan := source.Forward
	runtimeKey := backingpostgresruntime.Key(plan.Environment, plan.Service)
	originalKey := PostgresRetainedPhysicalKey(plan.Environment, plan.PriorVolume, source.ForwardAttempt.WorkID)
	rows, err := repository.readExact(ctx, revision, runtimeKey, originalKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || loaded.receipt == nil || loaded.receipt.Attempt != ref || loaded.serving == nil ||
		loaded.serving.Request.Candidate != loaded.receipt.Request.Candidate {
		return zero, conflict(
			"PostgreSQL rollback cannot retain the candidate without its exact runtime and fence proof",
		)
	}
	forward, err := backingpostgresruntime.Decode(rows[0].Value)
	if err != nil {
		return zero, conflict("PostgreSQL rollback retained candidate differs from the reviewed serving generation")
	}
	render, exact := directPostgresRollbackCandidateRender(forward, source)
	if !exact {
		return zero, conflict("PostgreSQL rollback retained candidate differs from the reviewed serving generation")
	}
	artifact, workload, err := backingpostgresruntime.Select(forward)
	if err != nil || artifact.GetAuthorizedVolumeDir() != source.OriginalRuntime.AuthorizedVolumeDirectory {
		return zero, conflict("PostgreSQL rollback retained candidate lacks its owned Compose storage")
	}
	var volume change.RetainedPredecessorVolume
	for _, candidate := range artifact.GetVolumes() {
		if candidate.GetVolumeId() == plan.CandidateVolume {
			if volume.ID != "" || candidate.GetDockerName() != source.Serving.Candidate.Prepared.DataDockerName {
				return zero, conflict("PostgreSQL rollback retained candidate volume differs from the serving witness")
			}
			volume = change.RetainedPredecessorVolume{ID: candidate.GetVolumeId(), Key: candidate.GetComposeName()}
		}
	}
	fence, started := loaded.receipt.Request.Candidate, source.Serving.Candidate
	if fence.Storage != (change.PostgresStorageIdentity{Device: started.Prepared.DataDevice, Inode: started.Prepared.DataInode}) {
		return zero, conflict("PostgreSQL rollback retained candidate did not fence the serving volume inode")
	}
	checksum := sha256.Sum256(forward.Artifact)
	record := PostgresRetainedPhysical{
		RetiredBy:              ref,
		Action:                 workexecution.ActionRollback,
		ForwardTaskID:          source.ForwardAttempt.TaskID,
		ApprovedPlan:           terminal.Input,
		ServingProof:           *terminal.Result,
		FenceProof:             loaded.state.Progress.Receipts[0].Proof,
		PublishedAt:            *terminal.FinishedAt,
		ProjectID:              plan.BackingProject,
		EnvironmentID:          plan.Environment,
		ServiceID:              plan.Service,
		VolumeDirectory:        artifact.GetAuthorizedVolumeDir(),
		ServingVolumeAtCutover: plan.PriorVolume,
		Volume:                 volume,
		ArtifactSHA256:         hex.EncodeToString(checksum[:]),
		Fence:                  &fence,
		Runtime: &change.FenceTarget{
			Engine:           change.Postgres,
			ContainerID:      started.Prepared.ContainerID,
			StartedAt:        started.StartedAt,
			ImageID:          started.Prepared.LocalImageID,
			ProjectID:        plan.BackingProject,
			EnvironmentID:    plan.Environment,
			ServiceID:        plan.Service,
			ComposeName:      workload.GetComposeName(),
			AppliedPlanID:    plan.ID,
			RenderGeneration: render,
			DataVolumeID:     volume.ID,
			DataVolumeKey:    volume.Key,
			RestartPolicy:    change.RestartPolicy{Name: "no"},
		},
	}
	publication, err := postgresRetainedOwnerPublication(record)
	if err != nil {
		return zero, err
	}
	original, originalGuard, err := readPostgresRetainedOriginal(source, rows[1], rows[0].ModRevision, revision)
	if err != nil {
		keyvalue.ClearMutationValues(publication.Mutations)
		return zero, err
	}
	original.ReactivatedBy, original.ReactivationProof = &ref, terminal.Result
	if err := original.validate(); err != nil {
		keyvalue.ClearMutationValues(publication.Mutations)
		return zero, err
	}
	value, err := encode(postgresRetainedPhysicalKind, original)
	if err != nil {
		keyvalue.ClearMutationValues(publication.Mutations)
		return zero, err
	}
	publication.Conditions = append(
		publication.Conditions,
		keyvalue.Condition{Key: runtimeKey, ModRevision: rows[0].ModRevision},
		originalGuard,
	)
	publication.Mutations = append(
		publication.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: originalKey, Value: value},
	)
	return publication, nil
}

func readPostgresRetainedOriginal(
	source PostgresRollbackSource,
	row *keyvalue.KeyValue,
	publicationRevision, revision int64,
) (
	PostgresRetainedPhysical, keyvalue.Condition, error,
) {
	plan := source.Forward
	key := PostgresRetainedPhysicalKey(plan.Environment, plan.PriorVolume, source.ForwardAttempt.WorkID)
	original, err := decode[PostgresRetainedPhysical](postgresRetainedPhysicalKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision != publicationRevision || original.validate() != nil ||
		original.RetiredBy != source.ForwardAttempt ||
		original.ApprovedPlan != source.Cutover.Plan ||
		original.ArtifactSHA256 != source.OriginalRuntime.AppliedArtifactSHA256 ||
		original.Runtime == nil ||
		*original.Runtime != source.OriginalRuntime.Target ||
		original.Fence == nil ||
		*original.Fence != source.OriginalFence ||
		original.Volume.ID != plan.PriorVolume ||
		original.ServingVolumeAtCutover != plan.CandidateVolume ||
		original.RetainUntil != nil ||
		original.ReactivatedBy != nil ||
		plan.Operation == change.ChangeRuntime && !exactPostgresReplicationRollbackRetained(source, original) {
		return PostgresRetainedPhysical{}, keyvalue.Condition{}, conflict(
			"PostgreSQL rollback cannot reactivate a different or expired retained generation",
		)
	}
	return original, keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, nil
}

func directPostgresRollbackCandidateRender(
	forward backingpostgresruntime.Record,
	source PostgresRollbackSource,
) (uint64, bool) {
	if source.Forward.Operation == change.ChangeRuntime {
		runtime := forward.RuntimeChange
		if runtime == nil || runtime.RuntimeChange == nil || runtime.Attempt.ID != source.ForwardAttempt.AttemptID ||
			runtime.RuntimeChange.RestartGrant.OriginalGrant.Basis.Serving != source.Serving {
			return 0, false
		}
		return runtime.RenderGeneration, true
	}
	runtime := forward.Restore
	if runtime == nil || runtime.Restore == nil || runtime.Attempt.ID != source.ForwardAttempt.AttemptID ||
		runtime.Restore.Witness.Observation != source.Serving {
		return 0, false
	}
	return runtime.RenderGeneration, true
}
