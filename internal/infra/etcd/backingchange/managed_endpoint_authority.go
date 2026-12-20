package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedEndpointAuthorityKind = "backing-change-managed-endpoint-authority"

func managedEndpointAuthorityKey(workID string) string { return StateKey(workID) + "/managed-endpoint" }

// ReadManagedEndpointAssignment reopens only the immutable authority joined to
// the same work publication. It never grants any proxy effect.
func (repository *Repository) ReadManagedEndpointAssignment(ctx context.Context, ref AttemptRef, revision int64) (
	change.ManagedEndpointAuthority, workexecution.Input, error,
) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return change.ManagedEndpointAuthority{}, workexecution.Input{}, err
	}
	if !loaded.view.CurrentExecutor || !loaded.view.ActiveAttempt || loaded.state.Plan.Mode != change.Managed {
		return change.ManagedEndpointAuthority{}, workexecution.Input{}, conflict(
			"Managed endpoint delivery requires the current assigned Agent",
		)
	}
	authority, reference, _, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	return authority, reference, err
}

// CaptureManagedEndpointAuthority gives protected review an exact reference
// to retain alongside the approved Plan. A new endpoint cannot be selected
// when replaying the review or when dispatching the switch.
func CaptureManagedEndpointAuthority(
	plan change.Plan,
	authority change.ManagedEndpointAuthority,
) (workexecution.Input, error) {
	_, reference, err := encodeManagedEndpointAuthority(plan, authority)
	return reference, err
}

// PrepareManagedEndpointPublication must be joined with the native Plan and
// work publication after checking the protected review reference. A record
// written later is never considered a valid authority for the work item.
func PrepareManagedEndpointPublication(
	item workexecution.Item,
	plan change.Plan,
	authority change.ManagedEndpointAuthority,
	approved workexecution.Input,
) (workqueue.Change, error) {
	if ids.Validate(ids.KindWorkItem, item.ID) != nil || item.Operation != workexecution.BackingChange ||
		item.TargetID != plan.Service ||
		item.Input == nil ||
		*item.Input != authority.Plan ||
		item.AttemptNumber != 0 ||
		(item.Phase != workexecution.Waiting && item.Phase != workexecution.Ready) ||
		item.Placement.Executor != workexecution.Agent ||
		(item.Placement.HostID != "" && item.Placement.HostID != authority.HostID) {
		return workqueue.Change{}, conflict("Managed endpoint authority differs from its unexecuted native work")
	}
	raw, reference, err := encodeManagedEndpointAuthority(plan, authority)
	if err != nil {
		return workqueue.Change{}, err
	}
	if reference != approved {
		return workqueue.Change{}, conflict("Managed endpoint authority differs from its protected review")
	}
	key := managedEndpointAuthorityKey(item.ID)
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}, nil
}

func encodeManagedEndpointAuthority(
	plan change.Plan,
	authority change.ManagedEndpointAuthority,
) ([]byte, workexecution.Input, error) {
	authority.Proxy.StartedAt = authority.Proxy.StartedAt.UTC()
	reference, err := authority.Reference(plan)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	raw, err := encode(managedEndpointAuthorityKind, authority)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	return raw, reference, nil
}

func (repository *Repository) loadManagedEndpointAuthority(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	change.ManagedEndpointAuthority, workexecution.Input, keyvalue.Condition, error,
) {
	key := managedEndpointAuthorityKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return change.ManagedEndpointAuthority{}, workexecution.Input{}, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(values)
	authority, err := decode[change.ManagedEndpointAuthority](managedEndpointAuthorityKind, values[0], key, revision)
	reference, referenceErr := authority.Reference(loaded.state.Plan)
	publicationRevision := loaded.state.LockRevision
	if publicationRevision == 0 {
		publicationRevision = loaded.stateRevision
	}
	if err != nil || values[0].Version != 1 || values[0].ModRevision != publicationRevision ||
		authority.HostID != ref.Executor.HostID ||
		referenceErr != nil {
		return change.ManagedEndpointAuthority{}, workexecution.Input{}, keyvalue.Condition{}, conflict(
			"Managed endpoint authority was not sealed with this work",
		)
	}
	return authority, reference, keyvalue.Condition{Key: key, ModRevision: values[0].ModRevision}, nil
}
