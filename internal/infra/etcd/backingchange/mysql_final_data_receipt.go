package backingchange

import (
	"bytes"
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const mysqlFinalDataKind = "backing-change-mysql-final-data"

type MySQLFinalDataRequest struct {
	GrantRevision int64                                   `json:"grant_revision"`
	ObservedAt    time.Time                               `json:"observed_at"`
	FenceProof    workexecution.Input                     `json:"fence_proof"`
	Artifact      workexecution.Input                     `json:"artifact"`
	Observation   executionplan.MySQLFinalDataObservation `json:"observation"`
}

type PreparedMySQLFinalDataReceipt struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedMySQLFinalData struct {
	Attempt  AttemptRef            `json:"attempt"`
	Request  MySQLFinalDataRequest `json:"request"`
	Recovery []byte                `json:"recovery,omitempty"`
}

func mysqlFinalDataKey(workID string) string { return StateKey(workID) + "/mysql-final-data" }

// PrepareMySQLFinalDataReceipt stages an immutable proof alongside the native
// step-three receipt. The caller must fence its authenticated Agent session.
func (repository *Repository) PrepareMySQLFinalDataReceipt(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLFinalDataRequest, at time.Time,
) (PreparedMySQLFinalDataReceipt, error) {
	var zero PreparedMySQLFinalDataReceipt
	if request.GrantRevision <= 0 || request.ObservedAt.IsZero() || request.Artifact.Validate() != nil ||
		request.FenceProof.Validate() != nil || request.Observation.Validate() != nil {
		return zero, invalidMySQLFinalDataAuthority()
	}
	request.ObservedAt = request.ObservedAt.UTC()
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) < 2 ||
		plan.RestoreArtifact == nil || request.Artifact != *plan.RestoreArtifact || request.FenceProof != cutover.Receipts[1].Proof {
		return zero, invalidMySQLFinalDataAuthority()
	}
	if len(cutover.Receipts) > 2 {
		replayed, err := repository.replayMySQLFinalData(ctx, ref, revision, request, cutover.Receipts[2], at)
		if err != nil {
			return zero, err
		}
		access, err := repository.readMySQLCommittedCandidateAccessFromSnapshot(ctx, ref, loaded, at)
		if err != nil {
			return zero, err
		}
		if access.Proof != nil && access.Dormant != request.Observation.Candidate {
			return zero, invalidMySQLFinalDataAuthority()
		}
		replayed.Change.Conditions, err = JoinPostgresCredentialReadConditions(
			replayed.Change.Conditions,
			access.Conditions,
		)
		if err != nil {
			return zero, err
		}
		return replayed, nil
	}
	checkpoint := loaded.view.Checkpoint.Record
	if checkpoint == nil || checkpoint.Sequence != 5 || request.ObservedAt.Before(checkpoint.RecordedAt) ||
		request.ObservedAt.After(at) || !request.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, invalidMySQLFinalDataAuthority()
	}
	authority, err := repository.ReadMySQLFinalDataAuthority(ctx, ref, revision, request.GrantRevision, at)
	if err != nil {
		return zero, err
	}
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(authority.Grant.Inputs.Artifact, request.Artifact)
	if err != nil {
		return zero, err
	}
	if err := validateMySQLFinalDataObservation(request, authority.Candidate, authority.FenceReport, artifact.GetArchive()); err != nil {
		return zero, err
	}
	return repository.prepareMySQLFinalDataWitness(ctx, ref, revision, request, authority.Grant, at)
}

func validateMySQLFinalDataObservation(request MySQLFinalDataRequest, candidate MySQLFenceCandidateAuthority,
	fence *agentpb.BackingChangeMySQLFenceReport, archive *agentpb.BackupInstanceArchiveEvidence,
) error {
	actual, adopted := request.Observation, candidate.Adopted
	if archive.GetFormat() != agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 ||
		!bytes.Equal(
			actual.CatalogSHA256[:],
			archive.GetCatalogInventorySha256(),
		) || actual.Candidate != candidate.Dormant ||
		!bytes.Equal(actual.TreeSHA256[:], adopted.GetTreeSha256()) ||
		actual.Bytes != adopted.GetBytes() || actual.Entries != adopted.GetEntries() ||
		actual.Storage.Device != adopted.GetTargetDevice() || actual.Storage.Inode != adopted.GetTargetInode() ||
		actual.Storage.ServerUUID != adopted.GetServerUuid() || actual.Candidate.DataDockerName != adopted.GetDockerVolume() {
		return invalidMySQLFinalDataAuthority()
	}
	switch {
	case fence.GetAbsence() != nil && fence.GetPresent() == nil:
		if actual.ConsumerDockerID != fence.GetAbsence().GetConsumerDockerId() {
			return invalidMySQLFinalDataAuthority()
		}
	case fence.GetPresent() != nil && fence.GetAbsence() == nil:
		original := fence.GetPresent().GetStorage()
		if original == nil || actual.Storage.ServerUUID == original.GetServerUuid() ||
			actual.Storage.Device == original.GetDevice() && actual.Storage.Inode == original.GetInode() {
			return invalidMySQLFinalDataAuthority()
		}
	default:
		return invalidMySQLFinalDataAuthority()
	}
	return nil
}

func (repository *Repository) prepareMySQLFinalDataWitness(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLFinalDataRequest, grant PreparedInstanceGrant, at time.Time,
) (PreparedMySQLFinalDataReceipt, error) {
	var zero PreparedMySQLFinalDataReceipt
	raw, err := encode(mysqlFinalDataKind, storedMySQLFinalData{Attempt: ref, Request: request})
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{
		Effect:   grant.Effect,
		Observed: grant.Effect.Target,
		Proof:    evidence(raw, grant.Effect.Plan),
	}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: request.GrantRevision},
		at,
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	key := mysqlFinalDataKey(ref.WorkID)
	witness := workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}
	joined, err := workqueue.JoinChanges(prepared.Change, grant.Change, witness)
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return PreparedMySQLFinalDataReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func (repository *Repository) replayMySQLFinalData(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request MySQLFinalDataRequest,
	receipt change.Receipt,
	at time.Time,
) (PreparedMySQLFinalDataReceipt, error) {
	var zero PreparedMySQLFinalDataReceipt
	saved, savedRevision, guards, err := readMySQLCommittedReceipt[storedMySQLFinalData](ctx, repository, ref, revision,
		receipt, mysqlFinalDataKey(ref.WorkID), mysqlFinalDataKind)
	if err != nil {
		return zero, err
	}
	if receipt.Effect.Step != change.VerifyFinalData || receipt.Effect.Sequence != 3 || saved.Attempt != ref ||
		saved.Request != request || request.GrantRevision != guards[2].ModRevision {
		return zero, invalidMySQLFinalDataAuthority()
	}
	prepared, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: request.GrantRevision},
		at,
	)
	if err != nil {
		return zero, err
	}
	if prepared.ReplayRevision != savedRevision {
		return zero, invalidMySQLFinalDataAuthority()
	}
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, guards)
	if err != nil {
		return zero, err
	}
	return PreparedMySQLFinalDataReceipt{PreparedReceipt: prepared, Receipt: receipt}, nil
}

func readMySQLCommittedReceipt[T any](ctx context.Context, repository *Repository, ref AttemptRef, revision int64,
	receipt change.Receipt, key, kind string,
) (T, int64, []keyvalue.Condition, error) {
	var zero T
	receiptKey, grantKey := ReceiptKey(
		ref.WorkID,
		receipt.Effect.Sequence,
	), GrantKey(
		ref.WorkID,
		receipt.Effect.Sequence,
	)
	values, err := repository.readExact(ctx, revision, key, receiptKey, grantKey)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(values)
	witness, err := decode[T](kind, values[0], key, revision)
	if err != nil || values[0].Version != 1 || receipt.Proof != evidence(values[0].Value, receipt.Effect.Plan) {
		return zero, 0, nil, invalidMySQLFinalDataAuthority()
	}
	native, err := decode[storedReceipt](receiptKind, values[1], receiptKey, revision)
	if err != nil || values[1].Version != 1 || values[1].ModRevision != values[0].ModRevision ||
		native.Attempt != ref || native.Report.Receipt != receipt || native.Report.GrantRevision <= 0 ||
		native.Report.GrantRevision >= values[1].ModRevision {
		return zero, 0, nil, invalidMySQLFinalDataAuthority()
	}
	grant, err := decode[storedGrant](grantKind, values[2], grantKey, revision)
	if err != nil || values[2].Version != 1 || values[2].ModRevision != native.Report.GrantRevision ||
		grant.Attempt != ref || grant.Effect != receipt.Effect {
		return zero, 0, nil, invalidMySQLFinalDataAuthority()
	}
	recorded := values[0].ModRevision
	return witness, recorded, []keyvalue.Condition{{Key: key, ModRevision: recorded},
		{Key: receiptKey, ModRevision: recorded}, {Key: grantKey, ModRevision: values[2].ModRevision}}, nil
}
