package backingchange

import (
	"context"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedEndpointDispatchKind = "backing-change-managed-endpoint-dispatch"
	managedEndpointReceiptKind  = "backing-change-managed-endpoint-observed"
)

type ManagedEndpointDispatch struct {
	Change         workqueue.Change
	Authority      change.ManagedEndpointAuthority
	AuthorityInput workexecution.Input
	Effect         change.Effect
	ReplayRevision int64
	AdmittedAt     time.Time
}

type storedManagedEndpointDispatch struct {
	Attempt       AttemptRef             `json:"attempt"`
	GrantRevision int64                  `json:"grant_revision"`
	Effect        change.Effect          `json:"effect"`
	Authority     workexecution.Input    `json:"authority"`
	AdmittedAt    time.Time              `json:"admitted_at"`
	Replacement   workexecution.Identity `json:"replacement,omitzero"`
}

type ManagedEndpointSwitchReceipt struct {
	PreparedReceipt
	Receipt change.Receipt
}

type storedManagedEndpointSwitch struct {
	Attempt             AttemptRef                                `json:"attempt"`
	Report              change.ManagedEndpointSwitchReport        `json:"report"`
	ReplicationRecovery *storedManagedEndpointReplicationRecovery `json:"replication_recovery,omitempty"`
}

func managedEndpointDispatchKey(workID string) string {
	return StateKey(workID) + "/managed-endpoint/dispatch"
}
func managedEndpointReceiptKey(workID string) string {
	return StateKey(workID) + "/managed-endpoint/observed"
}

func managedPostgresEndpointEffectKeys(workID string) []string {
	return []string{
		managedEndpointDispatchKey(workID),
		managedEndpointReceiptKey(workID),
		managedPostgresRestartActionKey(workID),
		managedReplicationEndpointContinuationKey(workID),
	}
}

// PrepareManagedEndpointDispatch permits only the active SwitchEndpoint grant
// to make its first mutation. A nonzero ReplayRevision identifies admission
// whose daemon-side result needs readback, not a second start of the mutation.
func (repository *Repository) PrepareManagedEndpointDispatch(
	ctx context.Context,
	ref AttemptRef,
	revision, grantRevision int64,
	at time.Time,
) (ManagedEndpointDispatch, error) {
	var zero ManagedEndpointDispatch
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	cutover := loaded.state.Cutover
	checkpoint := loaded.view.Checkpoint.Record
	if grantRevision <= 0 || loaded.stateRevision != grantRevision || cutover.Pending == nil ||
		cutover.Pending.Step != change.SwitchEndpoint ||
		checkpoint == nil ||
		at.Before(checkpoint.RecordedAt) {
		return zero, invalidManagedEndpointSwitch()
	}
	authority, input, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	effect, err := managedEndpointEffect(cutover, authority)
	if err != nil || effect != *cutover.Pending {
		return zero, invalidManagedEndpointSwitch()
	}
	var grant PreparedGrant
	if loaded.state.Plan.Operation == change.ChangeRuntime {
		guards, err := repository.readManagedPostgresReplicationSwitchGuards(
			ctx,
			ref,
			revision,
			loaded,
			authority,
			effect,
			at,
		)
		if err != nil {
			return zero, err
		}
		grant, err = repository.PrepareGrant(ctx, ref, revision, effect.Sequence, at)
		if err != nil {
			return zero, err
		}
		grant.Change.Conditions, err = JoinPostgresCredentialReadConditions(grant.Change.Conditions, guards)
		if err != nil {
			keyvalue.ClearMutationValues(grant.Change.Mutations)
			return zero, err
		}
	} else {
		instance, err := repository.PrepareInstanceGrant(ctx, ref, revision, effect.Sequence, at)
		if err != nil {
			return zero, err
		}
		defer clearInterruptedPostgresServingInputs(instance.Inputs)
		grant = instance.PreparedGrant
	}
	record := storedManagedEndpointDispatch{
		Attempt:       ref,
		GrantRevision: grantRevision,
		Effect:        effect,
		Authority:     input,
		AdmittedAt:    at.UTC(),
	}
	return repository.prepareManagedEndpointDispatch(
		ctx,
		revision,
		checkpoint.RecordedAt,
		authority,
		authorityGuard,
		record,
		grant,
	)
}

func (repository *Repository) prepareManagedEndpointDispatch(
	ctx context.Context,
	revision int64,
	grantedAt time.Time,
	authority change.ManagedEndpointAuthority,
	authorityGuard keyvalue.Condition,
	record storedManagedEndpointDispatch,
	grant PreparedGrant,
) (ManagedEndpointDispatch, error) {
	var zero ManagedEndpointDispatch
	if grant.ReplayRevision != record.GrantRevision || grant.Effect != record.Effect {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidManagedEndpointSwitch()
	}
	key := managedEndpointDispatchKey(record.Attempt.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	result := ManagedEndpointDispatch{
		Authority:      authority,
		AuthorityInput: record.Authority,
		Effect:         record.Effect,
		AdmittedAt:     record.AdmittedAt,
	}
	if values[0] != nil {
		saved, err := decode[storedManagedEndpointDispatch](managedEndpointDispatchKind, values[0], key, revision)
		if err != nil || values[0].Version != 1 || values[0].ModRevision <= record.GrantRevision ||
			!sameManagedEndpointDispatch(
				saved,
				record,
			) || saved.AdmittedAt.Before(grantedAt) || saved.AdmittedAt.After(record.AdmittedAt) {
			return zero, invalidManagedEndpointSwitch()
		}
		result.ReplayRevision = values[0].ModRevision
		result.AdmittedAt = saved.AdmittedAt
		result.Change.Conditions, err = keyvalue.MergeExactGuards(grant.Change.Conditions, []keyvalue.Condition{
			authorityGuard, {Key: key, ModRevision: result.ReplayRevision},
		})
		return result, err
	}
	raw, err := encode(managedEndpointDispatchKind, record)
	if err != nil {
		return zero, err
	}
	result.Change, err = workqueue.JoinChanges(
		grant.Change,
		workqueue.Change{Conditions: []keyvalue.Condition{authorityGuard, {Key: key}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
	)
	return result, err
}

// PrepareManagedEndpointReceipt co-commits the exact observation and native
// write-authority progress. It exposes no independent publication step.
func (repository *Repository) PrepareManagedEndpointReceipt(ctx context.Context, ref AttemptRef, revision int64,
	report change.ManagedEndpointSwitchReport, at time.Time,
) (ManagedEndpointSwitchReceipt, error) {
	var zero ManagedEndpointSwitchReceipt
	report.Proxy.StartedAt, report.ObservedAt = report.Proxy.StartedAt.UTC(), report.ObservedAt.UTC()
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	authority, input, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	effect, err := managedEndpointEffect(loaded.state.Cutover, authority)
	if err != nil || validateManagedEndpointReport(authority, input, effect, report) != nil {
		return zero, invalidManagedEndpointSwitch()
	}
	key, dispatchKey := managedEndpointReceiptKey(ref.WorkID), managedEndpointDispatchKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key, dispatchKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	dispatch, err := decode[storedManagedEndpointDispatch](
		managedEndpointDispatchKind,
		values[1],
		dispatchKey,
		revision,
	)
	expected := storedManagedEndpointDispatch{
		Attempt:       ref,
		GrantRevision: report.GrantRevision,
		Effect:        effect,
		Authority:     input,
	}
	if err != nil || values[1].Version != 1 || values[1].ModRevision != report.DispatchRevision ||
		!sameManagedEndpointDispatch(
			dispatch,
			expected,
		) || report.ObservedAt.Before(dispatch.AdmittedAt) || report.ObservedAt.After(at) ||
		!report.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, invalidManagedEndpointSwitch()
	}
	raw, err := encode(managedEndpointReceiptKind, storedManagedEndpointSwitch{Attempt: ref, Report: report})
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{
		Effect:                effect,
		Observed:              effect.Target,
		ObservedEndpointEpoch: effect.EndpointEpoch,
		Proof:                 evidence(raw, effect.Plan),
	}
	var replicationGuards []keyvalue.Condition
	var verifiedReplicationStep change.Step
	if loaded.state.Plan.Operation == change.ChangeRuntime {
		replicationGuards, err = repository.readManagedPostgresReplicationSwitchGuards(
			ctx,
			ref,
			revision,
			loaded,
			authority,
			effect,
			at,
		)
		if err != nil {
			return zero, err
		}
		verifiedReplicationStep = change.SwitchEndpoint
	}
	prepared, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: report.GrantRevision},
		at,
		verifiedReplicationStep,
	)
	if err != nil {
		return zero, err
	}
	if len(replicationGuards) != 0 {
		prepared.Change.Conditions, err = JoinPostgresCredentialReadConditions(
			prepared.Change.Conditions,
			replicationGuards,
		)
		if err != nil {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return zero, err
		}
	}
	guards := []keyvalue.Condition{authorityGuard, {Key: dispatchKey, ModRevision: report.DispatchRevision}}
	witness := workqueue.Change{Conditions: guards}
	if values[0] != nil {
		saved, err := decode[storedManagedEndpointSwitch](managedEndpointReceiptKind, values[0], key, revision)
		if err != nil || values[0].Version != 1 || values[0].ModRevision != prepared.ReplayRevision ||
			saved != (storedManagedEndpointSwitch{Attempt: ref, Report: report}) || evidence(values[0].Value, effect.Plan) != receipt.Proof {
			return zero, invalidManagedEndpointSwitch()
		}
		witness.Conditions = append(
			witness.Conditions,
			keyvalue.Condition{Key: key, ModRevision: prepared.ReplayRevision},
		)
		prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, witness.Conditions)
		return ManagedEndpointSwitchReceipt{PreparedReceipt: prepared, Receipt: receipt}, err
	}
	if prepared.ReplayRevision != 0 {
		return zero, invalidManagedEndpointSwitch()
	}
	witness.Conditions = append(witness.Conditions, keyvalue.Condition{Key: key})
	witness.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.Change, err = workqueue.JoinChanges(prepared.Change, witness)
	return ManagedEndpointSwitchReceipt{PreparedReceipt: prepared, Receipt: receipt}, err
}

func managedEndpointEffect(cutover change.Cutover, authority change.ManagedEndpointAuthority) (change.Effect, error) {
	const switchIndex = 4
	if len(cutover.Receipts) < switchIndex || cutover.Receipts[1].Effect.Step != change.FenceOriginal ||
		cutover.Receipts[1].Observed != authority.Original || cutover.Receipts[3].Effect.Step != change.EnableCandidate {
		return change.Effect{}, invalidManagedEndpointSwitch()
	}
	var effect change.Effect
	if len(cutover.Receipts) > switchIndex {
		effect = cutover.Receipts[switchIndex].Effect
	} else if cutover.Pending != nil {
		effect = *cutover.Pending
	}
	if effect.Step != change.SwitchEndpoint || effect.Sequence != switchIndex+1 || effect.Plan != authority.Plan ||
		effect.After != cutover.Receipts[3].Proof || effect.Target != cutover.Receipts[3].Observed ||
		effect.Target.VolumeID != authority.CandidateVolumeID || effect.EndpointEpoch != authority.Transition.After.Generation {
		return change.Effect{}, invalidManagedEndpointSwitch()
	}
	return effect, nil
}

func sameManagedEndpointDispatch(saved, requested storedManagedEndpointDispatch) bool {
	return saved.Attempt == requested.Attempt && saved.Effect == requested.Effect &&
		saved.Authority == requested.Authority &&
		saved.GrantRevision == requested.GrantRevision &&
		saved.Replacement == requested.Replacement &&
		!saved.AdmittedAt.IsZero()
}

func validateManagedEndpointReport(
	authority change.ManagedEndpointAuthority,
	input workexecution.Input,
	effect change.Effect,
	report change.ManagedEndpointSwitchReport,
) error {
	if report.GrantRevision <= 0 || report.DispatchRevision <= report.GrantRevision || report.Authority != input ||
		report.Original != authority.Original || report.Candidate != effect.Target || report.Proxy != authority.Proxy ||
		report.ObservedAt.IsZero() || report.ObservedAt.Before(report.Proxy.StartedAt) || !report.Observation.Converged(effect.EndpointEpoch) {
		return invalidManagedEndpointSwitch()
	}
	sealed, err := authority.Transition.Seal()
	if err != nil {
		return err
	}
	digest := sealed.AfterDigest()
	if report.ConfigSHA256 != hex.EncodeToString(digest[:]) {
		return invalidManagedEndpointSwitch()
	}
	return nil
}

func invalidManagedEndpointSwitch() error {
	return conflict("Managed endpoint switch differs from the exact approved route, native grant or observation")
}
