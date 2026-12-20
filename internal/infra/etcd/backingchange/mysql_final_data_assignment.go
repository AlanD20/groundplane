package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ReadMySQLCommittedFinalDataAssignment reconstructs the immutable transcript
// after reconnect. The original Stage 3 grant and receipt remain historical.
// This read neither grants nor authorizes a candidate Start.
func (repository *Repository) ReadMySQLCommittedFinalDataAssignment(ctx context.Context, ref AttemptRef, revision int64,
	at time.Time,
) (*agentpb.BackingChangeMySQLCommittedFinalData, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return nil, err
	}
	if err := loaded.validateRunning(at); err != nil {
		return nil, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) < 3 {
		return nil, invalidMySQLFinalDataAuthority()
	}
	authority, fenceRevision, err := repository.readMySQLFinalDataBasis(ctx, ref, revision, loaded, at)
	if err != nil {
		return nil, err
	}
	defer clearInterruptedPostgresServingInputs(authority.Candidate.Inputs)
	transcript, _, err := repository.readCommittedMySQLFinalDataTranscript(
		ctx,
		ref,
		revision,
		loaded,
		authority,
		fenceRevision,
		at,
	)
	return transcript, err
}

func (repository *Repository) readCommittedMySQLFinalDataTranscript(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, authority MySQLFinalDataAuthority, fenceRevision int64, at time.Time,
) (*agentpb.BackingChangeMySQLCommittedFinalData, []keyvalue.Condition, error) {
	cutover := loaded.state.Cutover
	receipt := cutover.Receipts[2]
	saved, recordedRevision, guards, err := readMySQLCommittedReceipt[storedMySQLFinalData](
		ctx,
		repository,
		ref,
		revision,
		receipt,
		mysqlFinalDataKey(ref.WorkID),
		mysqlFinalDataKind,
	)
	if err != nil {
		return nil, nil, err
	}
	candidate, request := authority.Candidate, saved.Request
	if saved.Attempt != ref || receipt.Effect.Step != change.VerifyFinalData || receipt.Effect.Sequence != 3 ||
		request.GrantRevision != guards[2].ModRevision || request.GrantRevision <= fenceRevision ||
		request.FenceProof != cutover.Receipts[1].Proof || receipt.Effect.After != request.FenceProof ||
		request.ObservedAt.Before(authority.FenceReport.GetObservedAt().AsTime()) || request.ObservedAt.After(at) ||
		!request.ObservedAt.Before(candidate.Attempt.Deadline) {
		return nil, nil, invalidMySQLFinalDataAuthority()
	}
	archive, err := executionplan.OpenBackupInstanceRestoreArtifact(candidate.Inputs.Artifact, request.Artifact)
	if err != nil {
		return nil, nil, err
	}
	if err := validateMySQLFinalDataObservation(request, candidate, authority.FenceReport, archive.GetArchive()); err != nil {
		return nil, nil, err
	}
	scope, err := executionplan.EncodeMySQLFinalDataScope(candidate.Attempt, receipt.Effect, request.GrantRevision)
	if err != nil {
		return nil, nil, err
	}
	delivery, err := authority.FinalDataDelivery(scope)
	if err != nil {
		return nil, nil, err
	}
	report, err := executionplan.EncodeMySQLFinalDataReport(scope, executionplan.MySQLFinalDataReport{
		ObservedAt: request.ObservedAt, Artifact: request.Artifact, FenceProof: request.FenceProof, Observation: request.Observation})
	if err != nil {
		return nil, nil, err
	}
	ack, err := executionplan.EncodeMySQLFinalDataAck(report, receipt, recordedRevision)
	if err != nil {
		return nil, nil, err
	}
	return &agentpb.BackingChangeMySQLCommittedFinalData{Delivery: delivery, Report: report, Ack: ack}, guards, nil
}

// FinalDataDelivery encodes the existing candidate and fence beneath a scope
// already validated by the Controller or reconstructed from committed history.
func (authority MySQLFinalDataAuthority) FinalDataDelivery(scope *agentpb.BackingChangeMySQLFinalDataScope) (
	*agentpb.BackingChangeMySQLFinalDataDelivery, error,
) {
	candidate := authority.Candidate
	evidence, err := executionplan.EncodeMySQLFenceCandidateDelivery(
		authority.FenceReport.GetScope(),
		candidate.Attempt,
		candidate.Fence,
		candidate.FenceRevision,
		executionplan.MySQLFenceCandidateEvidence{
			GrantedAt: candidate.FenceGranted, Verified: candidate.Verified, Dormant: candidate.Dormant,
			Launch: candidate.Launch, Loader: candidate.Loader, Shutdown: candidate.Shutdown,
			Stopped: candidate.Stopped, Transfer: candidate.Transfer, Adopted: candidate.Adopted,
			CertificateSHA256: candidate.CertificateSHA256, ReviewedConsumers: candidate.ReviewedConsumers,
		},
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLFinalDataDelivery{
		Scope: scope, Candidate: evidence, FenceReport: authority.FenceReport, FenceAck: authority.FenceAck,
	}, nil
}
