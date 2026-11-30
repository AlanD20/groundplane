package etcd

import (
	"context"
	"math"
	"time"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (ledger *ReleaseLedger) prepareCompletedBlueprintReleaseHistory(
	ctx context.Context,
	view workqueue.ResumeView,
	input releaseexecution.Input,
	completed BlueprintReleaseCompletion,
	at time.Time,
) (workqueue.Change, error) {
	return ledger.prepareBlueprintReleaseHistory(ctx, view, input, completed, nil, at)
}

func (ledger *ReleaseLedger) prepareBlueprintReleaseHistory(
	ctx context.Context,
	view workqueue.ResumeView,
	input releaseexecution.Input,
	completed BlueprintReleaseCompletion,
	recovery *releaseexecution.RecoveryInput,
	at time.Time,
) (workqueue.Change, error) {
	release := input.Release
	capture := releaseHistoryCapture{PublicationID: completed.PublicationID, OperationID: release.OperationId,
		TaskID: input.Attempt.TaskID, ReleaseID: release.ReleaseId, ServiceID: release.ServiceId,
		EnvironmentID: release.EnvironmentId, ProjectionRevision: completed.Predecessor.ProjectionRevision,
		Outcome: domain.StateCompleted, ServeCandidate: true, Attempts: []string{input.Attempt.ID}}
	if recovery != nil {
		if recovery.Validate() != nil || recovery.Group != nil || recovery.Forward.Result == nil ||
			view.Checkpoint.Record == nil {
			return workqueue.Change{}, releases.CorruptReleaseRecord()
		}
		capture.Outcome = domain.StateFailed
		if recovery.Forward.Outcome == workexecution.Cancelled || recovery.Forward.Outcome == workexecution.Superseded {
			capture.Outcome = domain.StateAborted
		} else if recovery.Failure.Reason == releaseexecution.DeadlineExpired {
			capture.Outcome = domain.StateTimedOut
		}
		capture.ServeCandidate = recovery.PreservesServing()
		capture.Attempts = []string{recovery.Forward.ID, recovery.Input.Attempt.ID}
	}
	if capture.ServeCandidate {
		if completed.Proof.Progress.Record == nil || completed.Proof.Progress.Record.Serving == nil {
			return workqueue.Change{}, releases.CorruptReleaseRecord()
		}
		capture.Proofs = append(capture.Proofs, completed.Proof.Progress.Record.Serving.Evidence.SHA256)
	}
	if recovery != nil {
		capture.Proofs = append(capture.Proofs, recovery.Forward.Result.SHA256, view.Checkpoint.Record.Evidence.SHA256)
	}
	return ledger.prepareReleaseHistoryAt(ctx, capture, view.Work.ReadRevision, at)
}

type releaseHistoryCapture struct {
	PublicationID, OperationID, TaskID  string
	ReleaseID, ServiceID, EnvironmentID string
	SourceReleaseID                     string
	ProjectionRevision                  int64
	Outcome                             domain.State
	ServeCandidate                      bool
	PreserveProjection                  bool
	Proofs, Attempts                    []string
}

func (ledger *ReleaseLedger) prepareReleaseHistoryAt(ctx context.Context, capture releaseHistoryCapture,
	revision int64, at time.Time,
) (workqueue.Change, error) {
	if capture.PreserveProjection && (capture.ServeCandidate || capture.Outcome == domain.StateCompleted ||
		capture.SourceReleaseID == "") {
		return workqueue.Change{}, releases.CorruptReleaseRecord()
	}
	keys := []string{
		releases.ReleaseIntentStagingKey(capture.PublicationID, capture.ReleaseID),
		releases.ReleaseCheckpointStagingKey(capture.PublicationID, capture.ReleaseID),
		releases.ReleaseProjectionKey(capture.ServiceID),
		releases.ReleaseTerminalKey(capture.ReleaseID),
		releases.ReleaseRetentionKey(capture.ReleaseID),
		releases.ReleaseManifestStagingKey(capture.PublicationID),
	}
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return workqueue.Change{}, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return workqueue.Change{}, releases.CorruptReleaseRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	conditions := make([]keyvalue.Condition, 0, len(keys))
	for index, value := range read.Values {
		if value != nil &&
			(value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision) {
			return workqueue.Change{}, releases.CorruptReleaseRecord()
		}
		conditions = append(conditions, keyvalue.Condition{Key: keys[index], ModRevision: keyvalue.RevisionOf(value)})
	}
	if read.Values[0] == nil || read.Values[1] == nil || read.Values[5] == nil ||
		read.Values[3] != nil || read.Values[4] != nil || keyvalue.RevisionOf(read.Values[2]) != capture.ProjectionRevision {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Release history or serving state changed before completion",
		)
	}
	manifest, err := releases.DecodeReleaseRecord[releases.ReleaseStagedManifest](
		read.Values[5].Value,
		"release-staged-manifest",
	)
	if err != nil || manifest.PublicationID != capture.PublicationID || manifest.OperationID != capture.OperationID ||
		len(manifest.Members) != 1 {
		return workqueue.Change{}, releases.CorruptReleaseRecord()
	}
	member := manifest.Members[0]
	intent, err := releases.DecodeReleaseRecord[domain.Intent](read.Values[0].Value, "release-intent")
	if err != nil || domain.ValidateIntent(intent) != nil || intent.ID != capture.ReleaseID ||
		intent.ServiceID != capture.ServiceID ||
		intent.EnvironmentID != capture.EnvironmentID ||
		intent.OperationID != capture.OperationID ||
		intent.OriginatingTaskID != capture.TaskID ||
		member.ReleaseID != intent.ID ||
		member.ServiceID != intent.ServiceID {
		return workqueue.Change{}, releases.CorruptReleaseRecord()
	}
	intentDigest, err := domain.Digest(intent)
	if err != nil || intentDigest != member.IntentDigest {
		return workqueue.Change{}, releases.CorruptReleaseRecord()
	}
	checkpoint, err := releases.DecodeReleaseRecord[domain.Checkpoint](read.Values[1].Value, "release-checkpoint")
	if err != nil || domain.ValidateCheckpoint(checkpoint) != nil || checkpoint.ReleaseID != intent.ID ||
		checkpoint.State != domain.StatePending || len(checkpoint.Evidence) != 0 || at.Before(checkpoint.UpdatedAt) {
		return workqueue.Change{}, releases.CorruptReleaseRecord()
	}
	checkpointDigest, err := domain.Digest(checkpoint)
	if err != nil || checkpointDigest != member.CheckpointDigest {
		return workqueue.Change{}, releases.CorruptReleaseRecord()
	}
	projection, err := decodeReleaseProjection(read.Values[2], capture.EnvironmentID, capture.ServiceID)
	if err != nil {
		return workqueue.Change{}, err
	}
	if capture.SourceReleaseID != "" && projection.ServingReleaseID != capture.SourceReleaseID {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Release history no longer serves the captured incumbent",
		)
	}
	if !capture.PreserveProjection {
		if projection.Revision == math.MaxUint64 {
			return workqueue.Change{}, errs.New(errs.KindStateConflict, "Service release revision is exhausted")
		}
		projection.EnvironmentID, projection.ServiceID = capture.EnvironmentID, capture.ServiceID
		if capture.ServeCandidate {
			projection.ServingReleaseID, projection.ServingSlot = capture.ReleaseID, intent.Slot
		}
		if capture.Outcome == domain.StateCompleted {
			projection.CurrentSuccessfulReleaseID = capture.ReleaseID
		}
		projection.ActiveOperationID = ""
		projection.Revision++
	}
	checkpoint.State, checkpoint.UpdatedAt = capture.Outcome, at
	// Detailed execution belongs to native work progress, not synthetic legacy
	// EffectEvidence. The retained summary names the actual attempt and proof.
	retention := releaseRollbackMaterial(intent, capture.Outcome, at)
	terminal := domain.TerminalSummary{ReleaseID: capture.ReleaseID, Outcome: capture.Outcome,
		FinalServingReleaseID: projection.ServingReleaseID, EffectDigests: capture.Proofs,
		AttemptIDs: capture.Attempts, RollbackMaterialDigest: retention.Digest, CompletedAt: at}
	mutations, err := releaseTerminalRecordMutations(
		keys[:5],
		checkpoint,
		terminal,
		retention,
		projection,
		!capture.PreserveProjection,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !capture.PreserveProjection {
		marked, err := gitgroupauthority.AppendMutations(
			mutations,
			gitgroupauthority.Environment(capture.EnvironmentID),
		)
		if err != nil {
			keyvalue.ClearMutationValues(mutations)
			return workqueue.Change{}, err
		}
		mutations = marked
	}
	return workqueue.Change{Conditions: conditions, Mutations: mutations}, nil
}
