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

const managedPostgresFenceShutdownKind = "backing-change-managed-postgres-fence-shutdown-takeover"

type managedPostgresFenceShutdown struct {
	Attempt         AttemptRef             `json:"attempt"`
	Replacement     workexecution.Identity `json:"replacement"`
	DisableRevision int64                  `json:"disable_revision"`
	DisableAt       time.Time              `json:"disable_at"`
	ObservedAt      time.Time              `json:"observed_at"`
	AdmittedAt      time.Time              `json:"admitted_at"`
	ExpiresAt       time.Time              `json:"expires_at"`
}

func managedPostgresFenceShutdownKey(workID string) string {
	return StateKey(workID) + "/postgres-fence/replacement-shutdown"
}

// PrepareInterruptedManagedPostgresFenceShutdown lets the current replacement
// consume the original pending fence's unused shutdown action. A repeated
// report can reopen that admission for inspection only.
func (repository *Repository) PrepareInterruptedManagedPostgresFenceShutdown(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	disableRevision int64,
	disableAt, observedAt, at time.Time,
) (PreparedPostgresFenceAction, error) {
	var zero PreparedPostgresFenceAction
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	scope, err := repository.readInterruptedManagedPostgresFence(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	if disableRevision <= scope.GrantRevision || disableRevision != scope.DisableRevision ||
		!scope.DisableAt.Equal(disableAt) ||
		!recordcodec.IsCanonicalUTC(observedAt) ||
		observedAt.Before(scope.DisableAt) ||
		!recordcodec.IsCanonicalUTC(at) ||
		observedAt.After(at) {
		return zero, conflict("Managed PostgreSQL replacement shutdown requires the exact restart exclusion preflight")
	}
	prepared := PreparedPostgresFenceAction{Change: workqueue.Change{Conditions: scope.Conditions}}
	if scope.ShutdownRevision != 0 {
		admission := scope.shutdownTakeover
		if admission == nil || admission.Replacement != replacement || !admission.ObservedAt.Equal(observedAt) {
			return zero, conflict("Managed PostgreSQL replacement shutdown has already been admitted")
		}
		prepared.ReplayRevision, prepared.AdmittedAt = scope.ShutdownRevision, scope.ShutdownAt
		return prepared, nil
	}
	if loaded.view.Work.Task.Task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked ||
		at.Sub(observedAt) > 30*time.Second {
		return zero, conflict("Managed PostgreSQL replacement shutdown authority or preflight expired")
	}
	admission := managedPostgresFenceShutdown{
		Attempt:         ref,
		Replacement:     replacement,
		DisableRevision: disableRevision,
		DisableAt:       disableAt,
		ObservedAt:      observedAt,
		AdmittedAt:      at,
		ExpiresAt:       at.Add(executionplan.ManagedPostgresFenceShutdownWindow),
	}
	raw, err := encode(managedPostgresFenceShutdownKind, admission)
	if err != nil {
		return zero, err
	}
	shutdown, err := encode(postgresFenceActionKind, storedPostgresFenceAction{Attempt: ref, AdmittedAt: at,
		Request: PostgresFenceActionRequest{GrantRevision: scope.GrantRevision, Action: PostgresFenceRequestShutdown,
			Target: scope.Original.Primary, Storage: scope.Original.PrimaryStorage, RestartDisabled: true}})
	if err != nil {
		clear(raw)
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{
		{
			Type:  keyvalue.MutationPut,
			Key:   postgresFenceActionKey(ref.WorkID, PostgresFenceRequestShutdown),
			Value: shutdown,
		},
		{Type: keyvalue.MutationPut, Key: managedPostgresFenceShutdownKey(ref.WorkID), Value: raw},
	}
	prepared.AdmittedAt = at
	return prepared, nil
}

func openManagedPostgresFenceShutdown(
	attempt workexecution.Attempt,
	ref AttemptRef,
	grantedAt time.Time,
	target change.FenceTarget,
	actions postgresFenceActions,
	row *keyvalue.KeyValue,
	key string,
	revision int64,
) (time.Time, *managedPostgresFenceShutdown, error) {
	if row == nil {
		if actions.ShutdownRevision != 0 &&
			managedPostgresFenceShutdownWindow(actions, target, grantedAt, attempt.Deadline) {
			return attempt.Deadline, nil, nil
		}
		if actions.ShutdownRevision == 0 &&
			validManagedPostgresFenceDisable(actions, target, grantedAt, attempt.Deadline) {
			return time.Time{}, nil, nil
		}
		return time.Time{}, nil, conflict("Managed PostgreSQL shutdown is missing exact admission timing")
	}
	saved, err := decode[managedPostgresFenceShutdown](managedPostgresFenceShutdownKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision != actions.ShutdownRevision ||
		actions.ShutdownRevision <= actions.DisabledRevision ||
		!validManagedPostgresFenceDisable(actions, target, grantedAt, attempt.Deadline) ||
		saved.Attempt != ref ||
		saved.Replacement.Validate() != nil ||
		saved.Replacement.Executor != workexecution.Agent ||
		saved.Replacement.HostID != ref.Executor.HostID ||
		saved.Replacement.Generation <= ref.Executor.Generation ||
		saved.DisableRevision != actions.DisabledRevision ||
		!saved.DisableAt.Equal(actions.DisabledAt) ||
		!recordcodec.IsCanonicalUTC(saved.ObservedAt) ||
		saved.ObservedAt.Before(saved.DisableAt) ||
		!recordcodec.IsCanonicalUTC(saved.AdmittedAt) ||
		!saved.AdmittedAt.Equal(actions.ShutdownAt) ||
		saved.ObservedAt.After(saved.AdmittedAt) ||
		saved.AdmittedAt.Sub(saved.ObservedAt) > 30*time.Second ||
		!recordcodec.IsCanonicalUTC(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(executionplan.ManagedPostgresFenceShutdownWindow)) {
		return time.Time{}, nil, conflict("Managed PostgreSQL replacement shutdown differs from its admitted action")
	}
	return saved.ExpiresAt, &saved, nil
}

func validManagedPostgresFenceDisable(
	actions postgresFenceActions,
	target change.FenceTarget,
	grantedAt, deadline time.Time,
) bool {
	return !postgresRestartOriginallyDisabled(target) && actions.DisabledRevision > 0 && !actions.DisabledAt.IsZero() &&
		!actions.DisabledAt.Before(grantedAt) && actions.DisabledAt.Before(deadline)
}
