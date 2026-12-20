package backingchange

import (
	"bytes"
	"context"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const mysqlRetainedPhysicalKind = "backing-mysql-retained-physical"

// A MySQL hold has no expiry or removal authority. Work collection preserves
// exact retained storage ownership independently of an operator's Task history.
type mysqlRetainedPhysical struct {
	RetiredBy     AttemptRef                       `json:"retired_by"`
	ProjectID     string                           `json:"project_id"`
	EnvironmentID string                           `json:"environment_id"`
	ServiceID     string                           `json:"service_id"`
	Volume        change.RetainedPredecessorVolume `json:"volume"`
	ServingVolume string                           `json:"serving_volume"`
	Approval      workexecution.Input              `json:"approval"`
	ServingProof  workexecution.Input              `json:"serving_proof"`
	FenceProof    workexecution.Input              `json:"fence_proof"`
	Runtime       *change.DirectPredecessor        `json:"runtime,omitempty"`
	Absence       *change.DirectPredecessorAbsence `json:"absence,omitempty"`
	Fence         MySQLFenceReceiptRequest         `json:"fence"`
	Connected     *mysqlRetainedConnectedLineage   `json:"connected,omitempty"`
}

type mysqlRetainedConnectedLineage struct {
	Consumers workexecution.Input              `json:"consumers"`
	Access    workexecution.Input              `json:"serving_access"`
	Started   MySQLStartedCandidateObservation `json:"started"`
}

func mysqlRetainedPhysicalKey(environmentID, volumeID, workID string) string {
	return "/v1/runtime/backing-mysql-retained/" + environmentID + "/" + volumeID + "/" + workID
}

func (repository *Repository) prepareMySQLRestoreRetention(
	ctx context.Context,
	view workqueue.View,
	state storedState,
	stateRevision int64,
	grantRow, publicationRow *keyvalue.KeyValue,
	final bool,
	owned *workqueue.Change,
) error {
	item, plan, receipts := view.Item.Item, state.Plan, state.Cutover.Receipts
	if state.Attempt == nil || state.Attempt.validate() != nil || state.Attempt.TaskID != item.TaskID ||
		state.Attempt.WorkID != item.ID || state.Attempt.Executor.HostID != item.Placement.HostID || len(receipts) != 6 ||
		item.Result == nil || plan.RestoreArtifact == nil || receipts[5].Effect.Step != change.VerifyServing || receipts[5].Proof != *item.Result {
		return invalidMySQLRetention()
	}
	ref := *state.Attempt
	loaded := snapshot{view: workqueue.ResumeView{Work: view}, state: state, stateRevision: stateRevision}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, view.ReadRevision, loaded)
	if err != nil {
		return err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(inputs.Artifact, *plan.RestoreArtifact)
	if err != nil ||
		artifact.GetArchive().
			GetFormat() !=
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 {
		return invalidMySQLRetention()
	}
	publicationKey := mysqlServingPublicationKey(item.ID)
	publication, err := decode[mysqlServingPublication](
		mysqlServingPublicationKind,
		publicationRow,
		publicationKey,
		view.ReadRevision,
	)
	if err != nil || !validMySQLRetentionPublication(publication, publicationRow, view, state, inputs, stateRevision) {
		return invalidMySQLRetention()
	}
	runtime, prior, err := inputs.validate(plan, ref.Executor.HostID)
	if err != nil {
		return err
	}
	candidate, firstReceiptRev, source, err := repository.prepareMySQLRestoreSourceRetirement(
		ctx,
		view.ReadRevision,
		state,
		stateRevision,
		grantRow,
		runtime,
		artifact,
	)
	if err != nil {
		return err
	}
	fence, fenceRev, fenceGuards, err := readMySQLCommittedReceipt[storedMySQLFenceReceipt](
		ctx,
		repository,
		ref,
		view.ReadRevision,
		receipts[1],
		mysqlFenceReceiptKey(item.ID),
		mysqlFenceReceiptKind,
	)
	if err != nil || fence.Attempt != ref || fence.Request.GrantRevision != fenceGuards[2].ModRevision ||
		fenceRev <= firstReceiptRev || fenceRev >= stateRevision || !mySQLCommittedFenceMatchesPrior(prior, fence.Request) {
		return invalidMySQLRetention()
	}
	var connected *mysqlRetainedConnectedLineage
	var connectedGuards []keyvalue.Condition
	if len(inputs.Access) != 0 {
		connected, connectedGuards, err = repository.readMySQLConnectedRetention(
			ctx,
			view.ReadRevision,
			state,
			stateRevision,
			inputs,
			prior,
			candidate,
			fence,
			fenceRev,
		)
		if err != nil {
			return err
		}
	}
	protection, err := repository.prepareMySQLRetainedPhysicalHold(
		ctx,
		view.ReadRevision,
		state,
		candidate,
		prior,
		fence.Request,
		reviewedMySQLFenceAttachIDs(inputs.Access),
		connected,
		final,
	)
	if err != nil {
		return err
	}
	owned.Conditions, err = JoinPostgresCredentialReadConditions(owned.Conditions,
		[]keyvalue.Condition{inputGuard, {Key: publicationKey, ModRevision: publicationRow.ModRevision}},
		source.Conditions, fenceGuards, protection.Conditions, connectedGuards)
	if err != nil {
		return err
	}
	owned.Mutations = append(append(owned.Mutations, source.Mutations...), protection.Mutations...)
	return nil
}

func (repository *Repository) prepareMySQLRestoreSourceRetirement(
	ctx context.Context,
	revision int64,
	state storedState,
	stateRevision int64,
	grantRow *keyvalue.KeyValue,
	runtime *agentpb.BackingInstanceRuntime,
	artifact *agentpb.BackupInstanceRestoreArtifact,
) (executionplan.DormantBackingCandidate, int64, workqueue.Change, error) {
	var zero executionplan.DormantBackingCandidate
	ref, receipt := *state.Attempt, state.Cutover.Receipts[0]
	grantKey := GrantKey(ref.WorkID, 1)
	grant, err := decode[storedGrant](grantKind, grantRow, grantKey, revision)
	if err != nil || grantRow.Version != 1 || grant.Attempt != ref || grant.Effect != receipt.Effect ||
		receipt.Effect.Step != change.VerifyCandidate {
		return zero, 0, workqueue.Change{}, invalidMySQLRetention()
	}
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		state.Plan.RecoveryPoint,
	)
	if err != nil {
		return zero, 0, workqueue.Change{}, err
	}
	key, dormantKey, receiptKey := instanceRestoreSourceIndexKey(
		digest,
	), mysqlDormantKey(
		ref.WorkID,
	), ReceiptKey(
		ref.WorkID,
		1,
	)
	rows, err := repository.readExact(ctx, revision, key, dormantKey, receiptKey)
	if err != nil {
		return zero, 0, workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(rows)
	index, err := decodeInstanceRestoreSourceIndex(rows[0], key, revision, digest)
	object := artifact.GetExpectedEvidence()
	if err != nil || rows[0].ModRevision != grantRow.ModRevision || index.Attempt != ref ||
		index.Plan != state.Cutover.Plan ||
		index.Artifact != *state.Plan.RestoreArtifact ||
		index.PointID != artifact.GetPointId() ||
		index.Evidence.SourceSizeBytes != object.GetSourceSizeBytes() ||
		index.Evidence.StoredSizeBytes != object.GetStoredSizeBytes() ||
		!bytes.Equal(index.Evidence.SourceSHA256[:], object.GetSourceSha256()) ||
		!bytes.Equal(index.Evidence.StoredSHA256[:], object.GetStoredSha256()) {
		return zero, 0, workqueue.Change{}, invalidMySQLRetention()
	}
	candidate, err := readCandidateCheckpoint[executionplan.DormantBackingCandidate](
		rows[1],
		dormantKey,
		grantRow.ModRevision,
		revision,
	)
	if err != nil || executionplan.ValidateVerifiedMySQLCandidate(candidate, state.Plan, runtime, receipt) != nil {
		return zero, 0, workqueue.Change{}, invalidMySQLRetention()
	}
	native, err := decode[storedReceipt](receiptKind, rows[2], receiptKey, revision)
	if err != nil || rows[2].Version != 1 || rows[2].ModRevision <= rows[1].ModRevision ||
		rows[2].ModRevision >= stateRevision ||
		native.Attempt != ref ||
		native.Report.Receipt != receipt ||
		native.Report.GrantRevision != grantRow.ModRevision {
		return zero, 0, workqueue.Change{}, invalidMySQLRetention()
	}
	return candidate, rows[2].ModRevision, workqueue.Change{
		Conditions: []keyvalue.Condition{
			{Key: grantKey, ModRevision: grantRow.ModRevision},
			{Key: key, ModRevision: rows[0].ModRevision},
			{Key: dormantKey, ModRevision: rows[1].ModRevision},
			{Key: receiptKey, ModRevision: rows[2].ModRevision},
		},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: key}},
	}, nil
}

func validMySQLRetentionPublication(publication mysqlServingPublication, row *keyvalue.KeyValue, view workqueue.View,
	state storedState, inputs InstanceInputs, stateRevision int64,
) bool {
	return row != nil && row.Version == 1 && row.ModRevision == view.Item.Revision && row.ModRevision > stateRevision &&
		publication.Attempt == *state.Attempt && publication.ServingProof == state.Cutover.Receipts[5].Proof &&
		publication.FenceProof == state.Cutover.Receipts[1].Proof && ids.Validate(ids.KindTask, publication.OriginalDesiredID) == nil &&
		publication.OriginalDesiredID != view.Task.Task.ID && publication.OriginalDesiredRevision > 0 &&
		publication.OriginalDesiredRevision < row.ModRevision && bytes.Equal(publication.OriginalRuntime, inputs.PriorRuntime) &&
		bytes.Equal(publication.OriginalAbsence, inputs.PriorAbsence)
}

func (repository *Repository) prepareMySQLRetainedPhysicalHold(
	ctx context.Context,
	revision int64,
	state storedState,
	candidate executionplan.DormantBackingCandidate,
	prior executionplan.BackingInstancePriorProof,
	fence MySQLFenceReceiptRequest,
	reviewedAttachIDs []string,
	connected *mysqlRetainedConnectedLineage,
	final bool,
) (workqueue.Change, error) {
	var zero workqueue.Change
	plan := state.Plan
	var volume change.RetainedPredecessorVolume
	if prior.Runtime != nil {
		target, present := prior.Runtime.Target, fence.Present
		if present == nil || !present.Storage.Valid() || mySQLFenceStorageOverlaps(present.Storage, candidate) ||
			present.Status != "exited" || !present.RestartDisabled || present.ExitCode != 0 || !present.EngineLogPrefix.Valid() ||
			!present.FinishedAt.After(present.StartedAt) || present.FinishedAt.After(fence.ObservedAt) {
			return zero, invalidMySQLRetention()
		}
		volume = change.RetainedPredecessorVolume{ID: target.DataVolumeID, Key: target.DataVolumeKey}
	} else {
		if err := validateMySQLFenceAbsence(fence.Absence, prior.Absence, candidate, reviewedAttachIDs); err != nil {
			return zero, err
		}
		retained := prior.Absence.RetainedVolume
		if retained == nil || !slices.Contains(fence.Absence.ObservedVolumeIDs, retained.ID) {
			return zero, nil
		}
		volume = *retained
	}
	if volume.Validate() != nil || volume.ID == plan.CandidateVolume || plan.PriorVolume != volume.ID {
		return zero, invalidMySQLRetention()
	}
	key := mysqlRetainedPhysicalKey(plan.Environment, volume.ID, state.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return zero, invalidMySQLRetention()
	}
	result := workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}}}
	if !final {
		return result, nil
	}
	value, err := encode(mysqlRetainedPhysicalKind, mysqlRetainedPhysical{RetiredBy: *state.Attempt,
		ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service, Volume: volume, ServingVolume: plan.CandidateVolume,
		Approval: state.Cutover.Plan, ServingProof: state.Cutover.Receipts[5].Proof, FenceProof: state.Cutover.Receipts[1].Proof,
		Runtime: prior.Runtime, Absence: prior.Absence, Fence: fence, Connected: connected})
	if err != nil {
		return zero, err
	}
	result.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}
	return result, nil
}

func invalidMySQLRetention() error {
	return conflict("MySQL restore history lacks exact committed serving, candidate or retained storage proof")
}
