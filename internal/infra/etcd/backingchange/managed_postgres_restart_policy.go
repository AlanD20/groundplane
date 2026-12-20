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
	managedPostgresRestartActionKind  = "backing-change-managed-postgres-restart-action"
	managedPostgresRestartReceiptKind = "backing-change-managed-postgres-restart-receipt"
	managedPostgresRestartWindow      = 2 * time.Minute
)

type ManagedPostgresRestartBasis struct {
	ServingRevision int64                                    `json:"serving_revision"`
	ServingProof    workexecution.Input                      `json:"serving_proof"`
	SwitchProof     workexecution.Input                      `json:"switch_proof"`
	EndpointInput   workexecution.Input                      `json:"endpoint_input"`
	Serving         executionplan.PostgresServingObservation `json:"serving"`
	EndpointEpoch   uint64                                   `json:"endpoint_epoch"`
	ConfigSHA256    string                                   `json:"config_sha256"`
	Policy          change.RestartPolicy                     `json:"policy"`
}

type ManagedPostgresRestartObservation struct {
	Serving       executionplan.PostgresServingObservation `json:"serving"`
	EndpointEpoch uint64                                   `json:"endpoint_epoch"`
	ConfigSHA256  string                                   `json:"config_sha256"`
	Policy        change.RestartPolicy                     `json:"policy"`
}

type ManagedPostgresRestartReport struct {
	Basis          ManagedPostgresRestartBasis       `json:"basis"`
	ActionRevision int64                             `json:"action_revision"`
	Observed       ManagedPostgresRestartObservation `json:"observed"`
}

type managedPostgresRestartAction struct {
	Attempt    AttemptRef                        `json:"attempt"`
	Actor      workexecution.Identity            `json:"actor"`
	Basis      ManagedPostgresRestartBasis       `json:"basis"`
	Before     ManagedPostgresRestartObservation `json:"before"`
	AdmittedAt time.Time                         `json:"admitted_at"`
	ExpiresAt  time.Time                         `json:"expires_at"`
}

type managedPostgresRestartReceipt struct {
	Attempt    AttemptRef                   `json:"attempt"`
	Actor      workexecution.Identity       `json:"actor"`
	Report     ManagedPostgresRestartReport `json:"report"`
	RecordedAt time.Time                    `json:"recorded_at"`
}

type ManagedPostgresRestartSnapshot struct {
	Basis           ManagedPostgresRestartBasis
	Switch          change.ManagedEndpointSwitchReport
	SwitchRevision  int64
	ActionRevision  int64
	AdmittedAt      time.Time
	ExpiresAt       time.Time
	ReceiptRevision int64
	ReceiptGuard    keyvalue.Condition
	ReceiptProof    workexecution.Input
	Receipt         *ManagedPostgresRestartReport
	Conditions      []keyvalue.Condition
	actionActor     workexecution.Identity
}

type PreparedManagedPostgresRestartAction struct {
	Change         workqueue.Change
	Basis          ManagedPostgresRestartBasis
	ReplayRevision int64
	AdmittedAt     time.Time
	ExpiresAt      time.Time
	Absent         bool
}

func managedPostgresRestartActionKey(workID string) string {
	return StateKey(workID) + "/managed-postgres-restart/action"
}

// ManagedPostgresRestartPolicyReceiptKey names the immutable proof row used by
// terminal promotion to bind the observed restart policy to this Work.
func ManagedPostgresRestartPolicyReceiptKey(workID string) string {
	return StateKey(workID) + "/managed-postgres-restart/receipt"
}

// PrepareManagedPostgresRestartAction records one dispatch authorization. A
// nil preflight is lookup-only. An existing action always permits readback only.
func (repository *Repository) PrepareManagedPostgresRestartAction(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	basis ManagedPostgresRestartBasis,
	switched change.ManagedEndpointSwitchReport,
	switchRevision int64,
	before *ManagedPostgresRestartObservation,
	at time.Time,
) (PreparedManagedPostgresRestartAction, error) {
	var zero PreparedManagedPostgresRestartAction
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	state, _, err := repository.readManagedPostgresRestartPolicy(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	if basis != state.Basis || switched != state.Switch || switchRevision != state.SwitchRevision ||
		!recordcodec.IsCanonicalUTC(at) || at.Before(loaded.view.Checkpoint.Record.RecordedAt) {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	guards, err := repository.readManagedPostgresRestartActorGuards(ctx, ref, loaded, actor, state.Conditions)
	if err != nil {
		return zero, err
	}
	prepared, err := prepareManagedPostgresRestartDispatch(ref, loaded, actor, state, before, at, guards)
	if err != nil || len(prepared.Change.Mutations) == 0 {
		return prepared, err
	}
	// An existing effect can be observed if forward work on the Host is
	// fenced. A new dispatch always compares that fence's exact absence.
	key := workqueue.HostForwardFenceKey(actor.HostID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil || values[0] != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		if err != nil {
			return zero, err
		}
		keyvalue.ClearValues(values)
		return zero, invalidManagedPostgresRestartPolicy()
	}
	prepared.Change.Conditions = append(prepared.Change.Conditions, keyvalue.Condition{Key: key})
	return prepared, nil
}

func prepareManagedPostgresRestartDispatch(ref AttemptRef, loaded snapshot, actor workexecution.Identity,
	state ManagedPostgresRestartSnapshot, before *ManagedPostgresRestartObservation, at time.Time,
	guards []keyvalue.Condition,
) (PreparedManagedPostgresRestartAction, error) {
	prepared := PreparedManagedPostgresRestartAction{Basis: state.Basis, Change: workqueue.Change{Conditions: guards}}
	if state.ActionRevision != 0 {
		prepared.ReplayRevision, prepared.AdmittedAt, prepared.ExpiresAt = state.ActionRevision, state.AdmittedAt, state.ExpiresAt
		return prepared, nil
	}
	if before == nil {
		prepared.Absent = true
		return prepared, nil
	}
	view := loaded.view
	if view.Work.Task.Task.Stop != nil || view.Work.Item.Item.ForwardRevoked ||
		!matchesManagedPostgresRestartObservation(state.Basis, *before, change.RestartPolicy{Name: "no"}, at) {
		return PreparedManagedPostgresRestartAction{}, invalidManagedPostgresRestartPolicy()
	}
	expires := at.Add(managedPostgresRestartWindow)
	if actor == ref.Executor {
		if view.Attempt.Attempt.Deadline.Before(expires) {
			expires = view.Attempt.Attempt.Deadline
		}
		if view.Work.Task.Task.Deadline.Before(expires) {
			expires = view.Work.Task.Task.Deadline
		}
	}
	if !expires.After(at) || !recordcodec.IsCanonicalUTC(expires) {
		return PreparedManagedPostgresRestartAction{}, invalidManagedPostgresRestartPolicy()
	}
	row := managedPostgresRestartAction{
		Attempt:    ref,
		Actor:      actor,
		Basis:      state.Basis,
		Before:     *before,
		AdmittedAt: at,
		ExpiresAt:  expires,
	}
	raw, err := encode(managedPostgresRestartActionKind, row)
	if err != nil {
		return PreparedManagedPostgresRestartAction{}, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: managedPostgresRestartActionKey(ref.WorkID), Value: raw},
	}
	prepared.AdmittedAt, prepared.ExpiresAt = at, expires
	return prepared, nil
}

func (repository *Repository) PrepareManagedPostgresRestartReport(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	switched change.ManagedEndpointSwitchReport,
	switchRevision int64,
	report ManagedPostgresRestartReport,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	state, saved, err := repository.readManagedPostgresRestartPolicy(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	if report.Basis != state.Basis || switched != state.Switch || switchRevision != state.SwitchRevision ||
		state.ActionRevision == 0 || report.ActionRevision != state.ActionRevision {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	if saved != nil {
		if saved.Actor != actor || saved.Report != report {
			return zero, invalidManagedPostgresRestartPolicy()
		}
		return PreparedReceipt{
			Change:         workqueue.Change{Conditions: state.Conditions},
			ReplayRevision: state.ReceiptRevision,
		}, nil
	}
	if !managedPostgresRestartReporterFollowsAction(actor, state.actionActor) ||
		!report.Observed.Serving.ObservedAt.After(state.AdmittedAt) ||
		!matchesManagedPostgresRestartObservation(state.Basis, report.Observed, state.Basis.Policy, at) {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	guards, err := repository.readManagedPostgresRestartActorGuards(ctx, ref, loaded, actor, state.Conditions)
	if err != nil {
		return zero, err
	}
	value, err := encode(
		managedPostgresRestartReceiptKind,
		managedPostgresRestartReceipt{Attempt: ref, Actor: actor, Report: report, RecordedAt: at},
	)
	if err != nil {
		return zero, err
	}
	return PreparedReceipt{Change: workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: ManagedPostgresRestartPolicyReceiptKey(ref.WorkID), Value: value},
	}}}, nil
}

func matchesManagedPostgresRestartObservation(
	basis ManagedPostgresRestartBasis,
	observed ManagedPostgresRestartObservation,
	policy change.RestartPolicy,
	at time.Time,
) bool {
	live, checked := observed.Serving, observed.Serving.ObservedAt
	return recordcodec.IsCanonicalUTC(at) && live.Validate() == nil &&
		live.Candidate == basis.Serving.Candidate && live.ServerVersion == basis.Serving.ServerVersion &&
		live.PostmasterStartedAt.Equal(
			basis.Serving.PostmasterStartedAt,
		) && !checked.Before(basis.Serving.ObservedAt) &&
		!checked.After(at) && at.Sub(checked) <= managedPostgresRestartWindow &&
		observed.EndpointEpoch == basis.EndpointEpoch && observed.ConfigSHA256 == basis.ConfigSHA256 && observed.Policy == policy
}

func invalidManagedPostgresRestartPolicy() error {
	return conflict(
		"Managed PostgreSQL restart policy requires its exact healthy primary, proxy epoch and committed serving proof",
	)
}
