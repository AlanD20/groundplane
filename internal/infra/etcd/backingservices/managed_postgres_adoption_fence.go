package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedAdoptionFenceActionKind  = "backing-managed-postgres-adoption-fence-action"
	managedAdoptionFenceReceiptKind = "backing-managed-postgres-adoption-fence-receipt"
	managedAdoptionFenceWindow      = 2 * time.Minute
)

type storedManagedAdoptionFenceAction struct {
	Executor   workexecution.Identity                           `json:"executor"`
	Action     executionplan.ManagedPostgresAdoptionFenceAction `json:"action"`
	AdmittedAt time.Time                                        `json:"admitted_at"`
	ExpiresAt  time.Time                                        `json:"expires_at"`
}

type storedManagedAdoptionFenceReceipt struct {
	Executor   workexecution.Identity                           `json:"executor"`
	Report     executionplan.ManagedPostgresAdoptionFenceReport `json:"report"`
	RecordedAt time.Time                                        `json:"recorded_at"`
}

type PreparedManagedPostgresAdoptionFenceAction struct {
	Change workqueue.Change
	// Revision zero is an uncommitted proposal and never authorizes Docker.
	Grant executionplan.ManagedPostgresAdoptionFenceGrant
}

type PreparedManagedPostgresAdoptionFenceReceipt struct {
	Change   workqueue.Change
	Proof    workexecution.Input
	Revision int64
}

type ManagedPostgresAdoptionFenceSnapshot struct {
	Disable         executionplan.ManagedPostgresAdoptionFenceGrant
	Shutdown        executionplan.ManagedPostgresAdoptionFenceGrant
	Report          *executionplan.ManagedPostgresAdoptionFenceReport
	ReceiptRevision int64
	Proof           workexecution.Input
}

// ReadManagedPostgresAdoptionFence permits an authenticated reconnect to
// inspect the current attempt's exact chain without requesting another grant.
func (repository *Repository) ReadManagedPostgresAdoptionFence(ctx context.Context, queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization, ref ManagedPostgresAdoptionAttempt, volumeRoot string,
) (ManagedPostgresAdoptionFenceSnapshot, error) {
	_, chain, err := repository.loadManagedAdoptionFence(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return ManagedPostgresAdoptionFenceSnapshot{}, err
	}
	result := ManagedPostgresAdoptionFenceSnapshot{
		Disable: chain.Disable.reopen(chain.DisableRevision), Shutdown: chain.Shutdown.reopen(chain.ShutdownRevision),
		ReceiptRevision: chain.ReceiptRevision,
	}
	if chain.ReceiptRevision != 0 {
		report := chain.Receipt.Report
		result.Report, result.Proof = &report, chain.Proof
	}
	return result, nil
}

func (saved storedManagedAdoptionFenceAction) reopen(revision int64) executionplan.ManagedPostgresAdoptionFenceGrant {
	return executionplan.ManagedPostgresAdoptionFenceGrant{Action: saved.Action, Revision: revision,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt}
}

func managedAdoptionFenceKey(workID string, stage string) string {
	return ManagedPostgresAdoptionWorkKey(workID) + "/fence/" + stage
}

// PrepareManagedPostgresAdoptionFenceAction is gated on existing native Start,
// exact current Agent authorization and every owned running resource claim.
// The same action reopens its immutable revision for readback only.
func (repository *Repository) PrepareManagedPostgresAdoptionFenceAction(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	action executionplan.ManagedPostgresAdoptionFenceAction,
	volumeRoot string,
	at time.Time,
) (PreparedManagedPostgresAdoptionFenceAction, error) {
	basis, chain, err := repository.loadManagedAdoptionFence(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return PreparedManagedPostgresAdoptionFenceAction{}, err
	}
	return prepareManagedAdoptionFenceAction(basis, chain, action, at)
}

func prepareManagedAdoptionFenceAction(basis managedAdoptionFenceBasis, chain managedAdoptionFenceChain,
	action executionplan.ManagedPostgresAdoptionFenceAction, at time.Time,
) (PreparedManagedPostgresAdoptionFenceAction, error) {
	var zero PreparedManagedPostgresAdoptionFenceAction
	attempt, task, item := basis.View.Attempt.Attempt, basis.View.Work.Task.Task, basis.View.Work.Item.Item
	var stage uint64
	var previous int64
	var saved storedManagedAdoptionFenceAction
	var revision int64
	switch action.Action {
	case executionplan.ManagedPostgresAdoptionDisableRestart:
		stage, saved, revision = 1, chain.Disable, chain.DisableRevision
	case executionplan.ManagedPostgresAdoptionRequestShutdown:
		stage, saved, revision = 2, chain.Shutdown, chain.ShutdownRevision
		previous = chain.DisableRevision
		if previous <= 0 {
			return zero, invalidManagedPostgresAdoptionFence()
		}
	default:
		return zero, invalidManagedPostgresAdoptionFence()
	}
	if action != basis.action(action.Action, previous) || !recordcodec.IsCanonicalUTC(at) ||
		at.Before(*attempt.StartedAt) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	if revision > 0 {
		// In particular, reconnect after a lost commit response must never
		// receive Fresh, even while the original window remains open.
		if at.Before(saved.AdmittedAt) {
			return zero, invalidManagedPostgresAdoptionFence()
		}
		return PreparedManagedPostgresAdoptionFenceAction{
			Change: workqueue.Change{Conditions: chain.Guards},
			Grant:  saved.reopen(revision),
		}, nil
	}
	if task.Stop != nil || item.ForwardRevoked || !at.Before(task.Deadline) || !at.Before(attempt.Deadline) ||
		stage != chain.Sequence+1 || stage == 2 && at.Before(chain.Disable.AdmittedAt) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	saved = storedManagedAdoptionFenceAction{Executor: attempt.Executor, Action: action, AdmittedAt: at,
		ExpiresAt: managedAdoptionActionExpiry(at, attempt.Deadline, task.Deadline)}
	raw, err := recordcodec.Encode(managedAdoptionFenceActionKind, saved)
	if err != nil {
		return zero, err
	}
	extra := []keyvalue.Condition{{Key: workqueue.HostForwardFenceKey(attempt.Executor.HostID)}}
	change, _, err := basis.checkpoint(chain, stage, string(action.Action), raw, at, extra)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresAdoptionFenceAction{
		Change: change,
		Grant: executionplan.ManagedPostgresAdoptionFenceGrant{
			Action: action, AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt},
	}, nil
}

// PrepareManagedPostgresAdoptionFenceReceipt settles the already-authorized
// clean shutdown while the original native Work and owner remain present.
// It never grants storage transfer or endpoint reassignment.
func (repository *Repository) PrepareManagedPostgresAdoptionFenceReceipt(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	report executionplan.ManagedPostgresAdoptionFenceReport,
	volumeRoot string,
	at time.Time,
) (PreparedManagedPostgresAdoptionFenceReceipt, error) {
	basis, chain, err := repository.loadManagedAdoptionFence(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return PreparedManagedPostgresAdoptionFenceReceipt{}, err
	}
	return prepareManagedAdoptionFenceReceipt(basis, chain, report, at)
}

func prepareManagedAdoptionFenceReceipt(basis managedAdoptionFenceBasis, chain managedAdoptionFenceChain,
	report executionplan.ManagedPostgresAdoptionFenceReport, at time.Time,
) (PreparedManagedPostgresAdoptionFenceReceipt, error) {
	var zero PreparedManagedPostgresAdoptionFenceReceipt
	if !recordcodec.IsCanonicalUTC(at) || report.ObservedAt.After(at) || chain.Sequence < 2 ||
		!basis.validFenceReport(chain, report, at) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	if chain.ReceiptRevision > 0 {
		if report != chain.Receipt.Report || at.Before(chain.Receipt.RecordedAt) {
			return zero, invalidManagedPostgresAdoptionFence()
		}
		return PreparedManagedPostgresAdoptionFenceReceipt{Change: workqueue.Change{Conditions: chain.Guards},
			Revision: chain.ReceiptRevision, Proof: chain.Proof}, nil
	}
	if at.Sub(report.ObservedAt) > 30*time.Second {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	saved := storedManagedAdoptionFenceReceipt{
		Executor:   basis.View.Attempt.Attempt.Executor,
		Report:     report,
		RecordedAt: at,
	}
	raw, err := recordcodec.Encode(managedAdoptionFenceReceiptKind, saved)
	if err != nil {
		return zero, err
	}
	change, proof, err := basis.checkpoint(chain, 3, managedAdoptionCleanStop, raw, at, nil)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresAdoptionFenceReceipt{Change: change, Proof: proof}, nil
}

func (basis managedAdoptionFenceBasis) validFenceReport(chain managedAdoptionFenceChain,
	report executionplan.ManagedPostgresAdoptionFenceReport, recordedAt time.Time,
) bool {
	facts, attempt := basis.Reservation.plan.Preflight, basis.View.Attempt.Attempt
	return chain.DisableRevision > 0 && chain.ShutdownRevision > chain.DisableRevision &&
		report.DisableRevision == chain.DisableRevision && report.ShutdownRevision == chain.ShutdownRevision &&
		report.AttemptID == attempt.ID && report.WorkInput == attempt.Input && report.Approved == basis.Approved &&
		report.ContainerID == facts.ContainerID && report.Storage == facts.Storage && report.VolumeID == facts.VolumeID &&
		report.VolumeKey == facts.VolumeKey && report.ConsumerDockerID == facts.ConsumerDockerID && report.EndpointID == facts.ConsumerEndpointID &&
		recordcodec.IsCanonicalUTC(report.StartedAt) && report.StartedAt.Equal(facts.StartedAt) &&
		report.Exited && report.RestartDisabled && report.ExitCode == 0 && report.AliasVacant &&
		recordcodec.IsCanonicalUTC(report.FinishedAt) && recordcodec.IsCanonicalUTC(report.ObservedAt) &&
		!report.FinishedAt.Before(chain.Shutdown.AdmittedAt) && report.FinishedAt.Before(chain.Shutdown.ExpiresAt) &&
		!report.ObservedAt.Before(report.FinishedAt) && report.ObservedAt.Before(attempt.Deadline) &&
		!recordedAt.Before(report.ObservedAt)
}

func managedAdoptionActionExpiry(at, attemptDeadline, taskDeadline time.Time) time.Time {
	expires := at.Add(managedAdoptionFenceWindow)
	for _, deadline := range []time.Time{attemptDeadline, taskDeadline} {
		if deadline.Before(expires) {
			expires = deadline
		}
	}
	return expires
}

func (basis managedAdoptionFenceBasis) checkpoint(chain managedAdoptionFenceChain, sequence uint64, stage string,
	raw []byte, at time.Time, extra []keyvalue.Condition,
) (workqueue.Change, workexecution.Input, error) {
	attempt := basis.View.Attempt.Attempt
	proof := managedAdoptionFenceEvidence(attempt.Input, raw)
	native, err := workqueue.PrepareCheckpoint(
		basis.View.Work.Item,
		basis.View.Attempt,
		basis.View.Checkpoint,
		workexecution.Checkpoint{
			AttemptID:  attempt.ID,
			Sequence:   sequence,
			StageID:    managedAdoptionFenceStage(basis.View.Work.Task.Task, stage),
			Evidence:   proof,
			RecordedAt: at,
		},
	)
	if err != nil {
		return workqueue.Change{}, workexecution.Input{}, err
	}
	key := managedAdoptionFenceKey(attempt.WorkItemID, stage)
	change, err := workqueue.JoinChanges(native, workqueue.Change{Conditions: append(chain.Guards, extra...),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}})
	return change, proof, err
}

func managedAdoptionFenceStage(task workexecution.Task, stage string) string {
	return ids.DeriveAt(ids.KindStep, task.CreatedAt, task.ID, "managed-postgres-adoption/fence/"+stage)
}

func managedAdoptionFenceEvidence(work workexecution.Input, raw []byte) workexecution.Input {
	digest := sha256.Sum256(raw)
	return workexecution.Input{ID: work.ID, SHA256: hex.EncodeToString(digest[:])}
}
