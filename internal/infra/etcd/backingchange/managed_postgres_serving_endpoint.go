package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// Reopen the stable proxy observation and the candidate that actually started.
// The proxy's listener and its private database upstream are distinct.
func (repository *Repository) readManagedPostgresServingEndpoint(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot,
) (executionplan.StartedBackingPostgresCandidate, []keyvalue.Condition, error) {
	endpoint, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, revision, loaded)
	return endpoint.started, endpoint.guards, err
}

type managedPostgresCommittedEndpoint struct {
	started             executionplan.StartedBackingPostgresCandidate
	report              change.ManagedEndpointSwitchReport
	admittedAt          time.Time
	guard               keyvalue.Condition
	guards              []keyvalue.Condition
	replicationRecovery *storedManagedEndpointReplicationRecovery
}

func (repository *Repository) readManagedPostgresCommittedEndpoint(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot,
) (managedPostgresCommittedEndpoint, error) {
	var zero managedPostgresCommittedEndpoint
	cutover := loaded.state.Cutover
	if loaded.state.Plan.Mode != change.Managed || len(cutover.Receipts) < 5 {
		return zero, invalidManagedEndpointSwitch()
	}
	authority, input, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	receipt := cutover.Receipts[4]
	effect, err := managedEndpointEffect(cutover, authority)
	if err != nil || effect != receipt.Effect {
		return zero, invalidManagedEndpointSwitch()
	}
	receiptKey := managedEndpointReceiptKey(ref.WorkID)
	saved, recorded, guards, err := readPostgresRestoreEvidence[storedManagedEndpointSwitch](
		ctx,
		repository,
		ref,
		revision,
		receipt,
		receiptKey,
		managedEndpointReceiptKind,
	)
	if err != nil {
		return zero, err
	}
	if saved.Attempt != ref || validateManagedEndpointReport(authority, input, effect, saved.Report) != nil ||
		saved.Report.DispatchRevision >= recorded || receipt.Observed != saved.Report.Candidate ||
		!slices.Contains(
			guards,
			keyvalue.Condition{Key: GrantKey(ref.WorkID, effect.Sequence), ModRevision: saved.Report.GrantRevision},
		) ||
		receipt.ObservedEndpointEpoch != authority.Transition.After.Generation {
		return zero, invalidManagedEndpointSwitch()
	}
	dispatchKey := managedEndpointDispatchKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, dispatchKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	dispatch, err := decode[storedManagedEndpointDispatch](managedEndpointDispatchKind, rows[0], dispatchKey, revision)
	expected := storedManagedEndpointDispatch{
		Attempt:       ref,
		GrantRevision: saved.Report.GrantRevision,
		Effect:        effect,
		Authority:     input,
		Replacement:   dispatch.Replacement,
	}
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != saved.Report.DispatchRevision ||
		rows[0].ModRevision <= saved.Report.GrantRevision || dispatch.AdmittedAt.IsZero() ||
		dispatch.AdmittedAt.After(saved.Report.ObservedAt) || !sameManagedEndpointDispatch(dispatch, expected) ||
		!validManagedEndpointDispatchOrigin(dispatch, loaded.view.Attempt.Attempt) {
		return zero, invalidManagedEndpointSwitch()
	}
	if loaded.state.Plan.Operation == change.ChangeRuntime && saved.ReplicationRecovery == nil &&
		(dispatch.Replacement != (workexecution.Identity{}) || !saved.Report.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline)) {
		return zero, invalidManagedEndpointSwitch()
	}
	started, startGuards, err := repository.readManagedPostgresEndpointStart(
		ctx,
		ref,
		revision,
		loaded,
		authority,
		saved.Report,
		dispatch.AdmittedAt,
	)
	if err != nil {
		return zero, err
	}
	recoveryGuard, err := repository.readManagedReplicationEndpointReceiptGuard(
		ctx,
		ref,
		revision,
		recorded,
		loaded,
		started,
		receipt,
		saved,
		dispatch,
	)
	if err != nil {
		return zero, err
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, startGuards, []keyvalue.Condition{
		authorityGuard, {Key: dispatchKey, ModRevision: saved.Report.DispatchRevision},
	})
	if err != nil {
		return zero, err
	}
	if recoveryGuard.Key != "" {
		guards, err = JoinPostgresCredentialReadConditions(guards, []keyvalue.Condition{recoveryGuard})
		if err != nil {
			return zero, err
		}
	}
	return managedPostgresCommittedEndpoint{started: started, report: saved.Report,
		admittedAt: dispatch.AdmittedAt,
		guard:      keyvalue.Condition{Key: receiptKey, ModRevision: recorded}, guards: guards,
		replicationRecovery: saved.ReplicationRecovery}, nil
}

func (repository *Repository) readManagedPostgresEndpointStart(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	authority change.ManagedEndpointAuthority,
	report change.ManagedEndpointSwitchReport,
	admittedAt time.Time,
) (executionplan.StartedBackingPostgresCandidate, []keyvalue.Condition, error) {
	var zero executionplan.StartedBackingPostgresCandidate
	cutover := loaded.state.Cutover
	if loaded.state.Plan.Operation == change.ChangeRuntime {
		active, err := repository.readPostgresReplicationEnabledServing(ctx, ref, revision, loaded, admittedAt)
		if err != nil {
			return zero, nil, err
		}
		runtime, runtimeGuards, err := repository.readPostgresReplicationRuntimeEvidence(
			ctx,
			ref,
			revision,
			loaded,
		)
		if err != nil {
			return zero, nil, err
		}
		defer clear(runtime.GetCompose().GetCanonicalYaml())
		if active.ReplayRevision >= report.GrantRevision || active.Started.ObservedAt.After(admittedAt) ||
			validateManagedPostgresReplicationSwitch(active, runtime, authority, cutover.Receipts[4].Effect) != nil {
			return zero, nil, invalidManagedEndpointSwitch()
		}
		guards, err := JoinPostgresCredentialReadConditions(active.Change.Conditions, runtimeGuards)
		return active.startedCandidate(), guards, err
	}
	start, guards, err := repository.readPostgresStartedObservation(ctx, ref, revision, cutover.Receipts[3])
	if err != nil {
		return zero, nil, err
	}
	if executionplan.ValidateManagedPostgresCandidateNetwork(start.Started, authority) != nil ||
		start.DispatchRevision >= report.GrantRevision || start.ObservedAt.After(admittedAt) {
		return zero, nil, invalidManagedEndpointSwitch()
	}
	return start.Started, guards, nil
}
