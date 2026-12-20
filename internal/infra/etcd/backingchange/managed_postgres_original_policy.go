package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedOriginalPolicyActionKind  = "backing-change-managed-postgres-original-policy-action"
	managedOriginalPolicyReceiptKind = "backing-change-managed-postgres-original-policy-receipt"
)

type ManagedPostgresOriginalPolicyObservation struct {
	RunningRevision     int64                          `json:"running_revision"`
	Topology            change.ManagedPostgresTopology `json:"topology"`
	Evidence            workexecution.Input            `json:"evidence"`
	ServerVersion       string                         `json:"server_version"`
	PostmasterStartedAt time.Time                      `json:"postmaster_started_at"`
}

type PreparedManagedPostgresOriginalPolicy struct {
	Change          workqueue.Change
	RunningRevision int64
	RunningEvidence workexecution.Input
	Policy          change.RestartPolicy
	AdmittedAt      time.Time
	ExpiresAt       time.Time
	ReplayRevision  int64
}

type managedOriginalPolicyAction struct {
	Attempt         AttemptRef                               `json:"attempt"`
	Actor           workexecution.Identity                   `json:"actor"`
	Process         [16]byte                                 `json:"process"`
	RunningEvidence workexecution.Input                      `json:"running_evidence"`
	Before          ManagedPostgresOriginalPolicyObservation `json:"before"`
	Policy          change.RestartPolicy                     `json:"policy"`
	AdmittedAt      time.Time                                `json:"admitted_at"`
	ExpiresAt       time.Time                                `json:"expires_at"`
}

type ManagedPostgresOriginalPolicyReport struct {
	ActionRevision int64                                    `json:"action_revision"`
	Observed       ManagedPostgresOriginalPolicyObservation `json:"observed"`
}

type managedOriginalPolicyReceipt struct {
	Attempt    AttemptRef                          `json:"attempt"`
	Actor      workexecution.Identity              `json:"actor"`
	Process    [16]byte                            `json:"process"`
	Report     ManagedPostgresOriginalPolicyReport `json:"report"`
	RecordedAt time.Time                           `json:"recorded_at"`
}

func managedOriginalPolicyKeys(ref AttemptRef) (action, receipt string) {
	prefix := StateKey(ref.WorkID) + "/interrupted-managed-original/" + ref.AttemptID
	return prefix + "/policy-action", prefix + "/policy-receipt"
}

type managedPostgresOriginalPolicyBasis struct {
	scope           ManagedPostgresOriginalRecovery
	running         ManagedPostgresOriginalRunningReport
	runningRevision int64
	guards          []keyvalue.Condition
}

func (repository *Repository) readManagedPostgresOriginalPolicyBasis(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (managedPostgresOriginalPolicyBasis, error) {
	var zero managedPostgresOriginalPolicyBasis
	scope, err := repository.ReadManagedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	running, runningRevision, guards, err := repository.readManagedPostgresOriginalRunning(
		ctx,
		ref,
		revision,
		scope,
		replacement,
		at,
	)
	if err != nil {
		return zero, err
	}
	scope.Inputs = InstanceInputs{}
	return managedPostgresOriginalPolicyBasis{
		scope:           scope,
		running:         running,
		runningRevision: runningRevision,
		guards:          guards,
	}, nil
}

// PrepareManagedPostgresOriginalPolicy admits at most one restoration of the
// original approved policy. Replay returns only the previous observation
// authority, including when a newer same-host process has taken over.
func (repository *Repository) PrepareManagedPostgresOriginalPolicy(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, before *ManagedPostgresOriginalPolicyObservation, at time.Time,
) (PreparedManagedPostgresOriginalPolicy, error) {
	var zero PreparedManagedPostgresOriginalPolicy
	at = at.UTC()
	basis, err := repository.readManagedPostgresOriginalPolicyBasis(ctx, ref, revision, replacement, at)
	if err != nil {
		return zero, err
	}
	actionKey, receiptKey := managedOriginalPolicyKeys(ref)
	rows, err := repository.readExact(ctx, revision, actionKey, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	policy := basis.scope.Original.Primary.RestartPolicy
	result := PreparedManagedPostgresOriginalPolicy{Change: workqueue.Change{Conditions: append(basis.guards,
		keyvalue.Condition{Key: actionKey, ModRevision: rollbackOptionalRevision(rows[0])},
		keyvalue.Condition{Key: receiptKey, ModRevision: rollbackOptionalRevision(rows[1])})},
		Policy: policy, RunningRevision: basis.runningRevision, RunningEvidence: basis.running.Evidence}
	if row := rows[0]; row != nil {
		action, err := openManagedOriginalPolicyAction(row, actionKey, revision, ref, basis, replacement, at)
		if err != nil {
			return zero, err
		}
		result.AdmittedAt, result.ExpiresAt, result.ReplayRevision = action.AdmittedAt, action.ExpiresAt, row.ModRevision
		return result, nil
	}
	if rows[1] != nil || before == nil ||
		!matchesManagedPostgresOriginalPolicyObservation(basis, *before, change.RestartPolicy{Name: "no"}, at) {
		return zero, conflict("Managed PostgreSQL original policy requires its exact running primary and prior policy")
	}
	action := managedOriginalPolicyAction{Attempt: ref, Actor: replacement, Process: basis.scope.process,
		RunningEvidence: basis.running.Evidence, Before: *before, Policy: policy, AdmittedAt: at,
		ExpiresAt: at.Add(executionplan.ManagedPostgresDormantCleanupWindow)}
	raw, err := encode(managedOriginalPolicyActionKind, action)
	if err != nil {
		return zero, err
	}
	result.AdmittedAt, result.ExpiresAt = action.AdmittedAt, action.ExpiresAt
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: actionKey, Value: raw}}
	return result, nil
}

func (repository *Repository) PrepareManagedPostgresOriginalPolicyReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	report ManagedPostgresOriginalPolicyReport,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	at = at.UTC()
	basis, err := repository.readManagedPostgresOriginalPolicyBasis(ctx, ref, revision, replacement, at)
	if err != nil {
		return zero, err
	}
	actionKey, receiptKey := managedOriginalPolicyKeys(ref)
	rows, err := repository.readExact(ctx, revision, actionKey, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	action, err := openManagedOriginalPolicyAction(rows[0], actionKey, revision, ref, basis, replacement, at)
	if err != nil || rows[0].ModRevision != report.ActionRevision ||
		report.Observed.Topology.ObservedAt.Before(action.AdmittedAt) {
		return zero, conflict("Managed PostgreSQL original policy readback has no exact prior action")
	}
	prepared := workqueue.Change{
		Conditions: append(basis.guards, keyvalue.Condition{Key: actionKey, ModRevision: report.ActionRevision},
			keyvalue.Condition{Key: receiptKey, ModRevision: rollbackOptionalRevision(rows[1])}),
	}
	receipt := managedOriginalPolicyReceipt{
		Attempt:    ref,
		Actor:      replacement,
		Process:    basis.scope.process,
		Report:     report,
		RecordedAt: at,
	}
	if row := rows[1]; row != nil {
		saved, err := decode[managedOriginalPolicyReceipt](managedOriginalPolicyReceiptKind, row, receiptKey, revision)
		receipt.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= report.ActionRevision || saved != receipt ||
			saved.RecordedAt.After(
				at,
			) || !matchesManagedPostgresOriginalPolicyObservation(basis, report.Observed, action.Policy, saved.RecordedAt) {
			return zero, conflict("Managed PostgreSQL original policy receipt differs from the accepted readback")
		}
		return PreparedReceipt{Change: prepared, ReplayRevision: row.ModRevision}, nil
	}
	if !matchesManagedPostgresOriginalPolicyObservation(basis, report.Observed, action.Policy, at) {
		return zero, conflict(
			"Managed PostgreSQL original policy did not verify the exact saved policy and running primary",
		)
	}
	raw, err := encode(managedOriginalPolicyReceiptKind, receipt)
	if err != nil {
		return zero, err
	}
	prepared.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: receiptKey, Value: raw}}
	return PreparedReceipt{Change: prepared}, nil
}

func openManagedOriginalPolicyAction(row *keyvalue.KeyValue, key string, revision int64, ref AttemptRef,
	basis managedPostgresOriginalPolicyBasis, replacement workexecution.Identity, at time.Time,
) (managedOriginalPolicyAction, error) {
	saved, err := decode[managedOriginalPolicyAction](managedOriginalPolicyActionKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision <= basis.runningRevision || saved.Attempt != ref ||
		saved.RunningEvidence != basis.running.Evidence || saved.Policy != basis.scope.Original.Primary.RestartPolicy ||
		!validManagedOriginalRecoveryProcess(ref, saved.Actor, saved.Process, replacement, basis.scope.process) ||
		saved.AdmittedAt.After(at) || !recordcodec.IsCanonicalUTC(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(executionplan.ManagedPostgresDormantCleanupWindow)) ||
		!matchesManagedPostgresOriginalPolicyObservation(
			basis,
			saved.Before,
			change.RestartPolicy{Name: "no"},
			saved.AdmittedAt,
		) {
		return managedOriginalPolicyAction{}, conflict(
			"Managed PostgreSQL original policy changed from its single durable action",
		)
	}
	return saved, nil
}

func matchesManagedPostgresOriginalPolicyObservation(
	basis managedPostgresOriginalPolicyBasis,
	observed ManagedPostgresOriginalPolicyObservation,
	policy change.RestartPolicy,
	at time.Time,
) bool {
	ready := basis.running
	topology := observed.Topology
	expected := ready.Topology
	expected.ObservedAt, expected.Primary.RestartPolicy = topology.ObservedAt, policy
	evidence, err := topology.Reference(basis.scope.Forward.Input.ID)
	return err == nil && topology == expected && evidence == observed.Evidence &&
		observed.RunningRevision == basis.runningRevision &&
		observed.ServerVersion == ready.ServerVersion &&
		observed.PostmasterStartedAt.Equal(ready.PostmasterStartedAt) &&
		recordcodec.IsCanonicalUTC(at) &&
		!topology.ObservedAt.Before(ready.Topology.ObservedAt) &&
		!topology.ObservedAt.After(at) &&
		at.Sub(topology.ObservedAt) <= 30*time.Second
}
