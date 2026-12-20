package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedOriginalPublicationKind = "backing-change-managed-postgres-original-publication"

type managedOriginalPublication struct {
	Attempt         AttemptRef            `json:"attempt"`
	Plan            workexecution.Input   `json:"plan"`
	PhaseRevision   int64                 `json:"phase_revision"`
	RetiredRevision int64                 `json:"retired_revision"`
	StartRevision   int64                 `json:"start_revision"`
	RunningRevision int64                 `json:"running_revision"`
	PolicyRevision  int64                 `json:"policy_revision"`
	PolicyProof     workexecution.Input   `json:"policy_proof"`
	Outcome         workexecution.Outcome `json:"outcome"`
	RecordedAt      time.Time             `json:"recorded_at"`
}

func managedOriginalPublicationKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-managed-original/" + ref.AttemptID + "/publication"
}

// PublishManagedPostgresOriginal adopts the original's verified
// restarted process and closes the interrupted restore in the same commit.
// The Blueprint, Envoy route and prior logical primary remain authoritative.
func (repository *Repository) PublishManagedPostgresOriginal(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, policyRevision int64, observed ManagedPostgresOriginalPolicyObservation,
	session []keyvalue.Condition, at time.Time,
) (int64, error) {
	prepared, err := repository.prepareManagedPostgresOriginalPublication(
		ctx,
		ref,
		revision,
		replacement,
		policyRevision,
		observed,
		at,
	)
	if err != nil {
		return 0, err
	}
	if prepared.ReplayRevision > 0 {
		conditions, err := keyvalue.MergeExactGuards(prepared.Change.Conditions, session)
		if err != nil {
			return 0, err
		}
		return prepared.ReplayRevision, repository.confirmGrantReplay(
			ctx,
			conditions,
			keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		)
	}
	committed, err := repository.commitPostgresServingPublication(ctx, prepared.Change, session)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, err
	}
	if !committed.Succeeded || committed.Revision <= policyRevision {
		return 0, conflict("Managed PostgreSQL original publication changed before commit")
	}
	return committed.Revision, nil
}

func (repository *Repository) prepareManagedPostgresOriginalPublication(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	policyRevision int64,
	observed ManagedPostgresOriginalPolicyObservation,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	if view.Attempt.Attempt.FinishedAt != nil {
		saved, guards, err := repository.readManagedOriginalPublication(
			ctx,
			view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil || saved.PolicyRevision != policyRevision ||
			!saved.RecordedAt.Equal(*view.Attempt.Attempt.FinishedAt) {
			return zero, conflict("Managed PostgreSQL original publication replay differs from terminal authority")
		}
		executor, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, replacement)
		if err != nil {
			return zero, err
		}
		return PreparedReceipt{
			Change:         workqueue.Change{Conditions: append(append(loaded.guards(ref), executor), guards...)},
			ReplayRevision: view.Attempt.Revision,
		}, nil
	}
	at = at.UTC()
	if !recordcodec.IsCanonicalUTC(at) {
		return zero, conflict("Managed PostgreSQL original publication requires a canonical completion time")
	}
	basis, err := repository.readManagedPostgresOriginalPolicyBasis(ctx, ref, revision, replacement, at)
	if err != nil {
		return zero, err
	}
	actionKey, policyKey := managedOriginalPolicyKeys(ref)
	publishedKey := managedOriginalPublicationKey(ref)
	scope := basis.scope
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		scope.Plan.RecoveryPoint,
	)
	if err != nil {
		return zero, err
	}
	sourceKey, firstGrant := instanceRestoreSourceIndexKey(digest), GrantKey(ref.WorkID, 1)
	keys := []string{actionKey, policyKey, publishedKey, sourceKey, firstGrant}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	action, err := openManagedOriginalPolicyAction(rows[0], actionKey, revision, ref, basis, replacement, at)
	if err != nil {
		return zero, err
	}
	policy, err := decode[managedOriginalPolicyReceipt](managedOriginalPolicyReceiptKind, rows[1], policyKey, revision)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != policyRevision ||
		policyRevision <= rows[0].ModRevision ||
		policy.Attempt != ref ||
		policy.Report.ActionRevision != rows[0].ModRevision ||
		policy.RecordedAt.After(at) ||
		policy.Report.Observed.Topology.ObservedAt.Before(action.AdmittedAt) ||
		!validManagedOriginalRecoveryProcess(ref, policy.Actor, policy.Process, replacement, scope.process) ||
		!matchesManagedPostgresOriginalPolicyObservation(
			basis,
			policy.Report.Observed,
			action.Policy,
			policy.RecordedAt,
		) {
		return zero, conflict(
			"Managed PostgreSQL original publication lacks its exact restored policy and running primary",
		)
	}
	if !matchesManagedPostgresOriginalPolicyObservation(basis, observed, action.Policy, at) ||
		observed.Topology.ObservedAt.Before(policy.Report.Observed.Topology.ObservedAt) {
		return zero, conflict(
			"Managed PostgreSQL original publication requires fresh readback of its approved restart policy",
		)
	}
	source, err := decodeInstanceRestoreSourceIndex(rows[3], sourceKey, revision, digest)
	if err != nil || rows[2] != nil || rows[4] == nil || rows[4].ModRevision != scope.CandidateGrant ||
		rows[3].ModRevision != scope.CandidateGrant || source.Attempt != ref || source.Plan != scope.Forward.Input {
		return zero, conflict(
			"Managed PostgreSQL original publication lost its exact original restore staging authority",
		)
	}
	policyProof := evidence(rows[1].Value, scope.Forward.Input)
	topology, err := repository.prepareManagedPostgresOriginalTopology(
		ctx,
		loaded,
		basis,
		replacement,
		policy.Report.Observed,
		policyProof,
		policyRevision,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(topology.Mutations)
	result, err := repository.prepareManagedOriginalPublicationResult(
		ctx,
		ref,
		loaded,
		basis,
		policyRevision,
		policyProof,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(result.Mutations)
	guards := append(
		basis.guards,
		keyvalue.Condition{Key: actionKey, ModRevision: rows[0].ModRevision},
		keyvalue.Condition{
			Key:         policyKey,
			ModRevision: policyRevision,
		},
		keyvalue.Condition{Key: sourceKey, ModRevision: scope.CandidateGrant},
		keyvalue.Condition{Key: firstGrant, ModRevision: scope.CandidateGrant},
	)
	joined, err := workqueue.JoinChanges(result, topology, workqueue.Change{Conditions: guards,
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: sourceKey}}})
	if err != nil {
		return zero, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return PreparedReceipt{Change: joined}, nil
}

func (repository *Repository) prepareManagedPostgresOriginalTopology(
	ctx context.Context,
	loaded snapshot,
	basis managedPostgresOriginalPolicyBasis,
	replacement workexecution.Identity,
	observed ManagedPostgresOriginalPolicyObservation,
	policyProof workexecution.Input,
	policyRevision int64,
) (workqueue.Change, error) {
	store, ok := repository.store.(interface {
		workqueue.Store
		Get(context.Context, string) (*keyvalue.GetResult, error)
	})
	if !ok {
		return workqueue.Change{}, conflict(
			"Managed PostgreSQL original publication requires Backing Service owner storage",
		)
	}
	owners, err := backingrecords.NewRepository(store)
	if err != nil {
		return workqueue.Change{}, err
	}
	scope, view := basis.scope, loaded.view
	owner, err := owners.ReadBackupOwner(ctx, scope.Plan.BackingProject, view.Work.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	current, err := owners.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil || current.Installation.Topology != scope.Original || current.Reference != *scope.Plan.PriorRuntime {
		return workqueue.Change{}, conflict(
			"Managed PostgreSQL original publication differs from the reviewed installed topology",
		)
	}
	ref := *loaded.state.Attempt
	_, policyKey := managedOriginalPolicyKeys(ref)
	return owners.PrepareManagedPostgresRecovery(ctx, owner, backingrecords.ManagedPostgresRecoveryInput{
		Forward: scope.Forward, Replacement: replacement, PriorReference: current.Reference, PriorRevision: current.Revision,
		Topology: observed.Topology, PolicyProof: policyProof,
		WorkGuard:    keyvalue.Condition{Key: workqueue.ItemKey(ref.WorkID), ModRevision: view.Work.Item.Revision},
		AttemptGuard: keyvalue.Condition{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: view.Attempt.Revision},
		RetiredGuard: keyvalue.Condition{
			Key:         managedOriginalRetiredKey(ref),
			ModRevision: basis.running.RetiredRevision,
		},
		StartGuard:  keyvalue.Condition{Key: managedOriginalRestartKey(ref), ModRevision: basis.running.StartRevision},
		PolicyGuard: keyvalue.Condition{Key: policyKey, ModRevision: policyRevision},
	})
}

func (repository *Repository) prepareManagedOriginalPublicationResult(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	basis managedPostgresOriginalPolicyBasis,
	policyRevision int64,
	policyProof workexecution.Input,
	at time.Time,
) (workqueue.Change, error) {
	scope, view := basis.scope, loaded.view
	completion, err := repository.work.ReadBackingManagedOriginalRecoveryAt(ctx, view, scope.PhaseRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	outcome := workexecution.Failed
	if view.Work.Task.Task.Stop != nil {
		outcome = view.Work.Task.Task.Stop.Outcome
	} else if view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	proof, err := encode(
		managedOriginalPublicationKind,
		managedOriginalPublication{Attempt: ref, Plan: scope.Forward.Input,
			PhaseRevision: scope.PhaseRevision, RetiredRevision: basis.running.RetiredRevision, StartRevision: basis.running.StartRevision,
			RunningRevision: basis.runningRevision, PolicyRevision: policyRevision, PolicyProof: policyProof, Outcome: outcome, RecordedAt: at},
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(proof)
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       evidence(proof, scope.Forward.Input),
		EffectsSettled: true,
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	locks, err := repository.prepareLockRelease(ctx, loaded, nil, ref)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	key := managedOriginalPublicationKey(ref)
	joined, err := workqueue.JoinChanges(settled, locks, workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: proof}}})
	if err != nil {
		return workqueue.Change{}, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, nil
}
