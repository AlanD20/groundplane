package backingchange

import (
	"context"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type ManagedPostgresConfigurationRead struct {
	Header     entrymaterialization.Header
	Reference  *agentpb.WorkConfigurationReference
	Descriptor *agentpb.MaterializeFile
	Record     taskmaterialization.Record
	Conditions []keyvalue.Condition
}

// ReadManagedPostgresConfiguration selects an acknowledged protected source
// only while the exact pending candidate grant owns configuration materialization.
// The caller must recheck the returned conditions with the session conditions
// immediately before releasing bytes to the authenticated Agent.
func (repository *Repository) ReadManagedPostgresConfiguration(ctx context.Context, ref AttemptRef, revision int64,
	stepID, destination string, now time.Time,
) (ManagedPostgresConfigurationRead, error) {
	var zero ManagedPostgresConfigurationRead
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	bound, guards, err := repository.managedPostgresConfigurationGrant(ctx, ref, revision, loaded, now)
	if err != nil {
		return zero, err
	}
	plan := bound.Plan
	header, reference, descriptor, err := executionplan.ManagedPostgresRestoreConfiguration(bound.Attempt, bound)
	if err != nil || header.StepID() != stepID || header.Destination() != destination {
		return zero, invalidManagedPostgresConfigurationRead()
	}
	configurations, err := runtimeconfiguration.New(repository.store)
	if err != nil {
		return zero, err
	}
	snapshot, headRevision, err := configurations.ReadAcknowledged(ctx, plan.Environment, revision)
	if err != nil {
		return zero, err
	}
	if headRevision <= 0 || headRevision >= loaded.state.LockRevision {
		return zero, invalidManagedPostgresConfigurationRead()
	}
	record, err := selectManagedPostgresConfiguration(snapshot, header, descriptor)
	if err != nil {
		return zero, err
	}
	conditions, err := JoinPostgresCredentialReadConditions(guards,
		[]keyvalue.Condition{{Key: runtimeconfiguration.HeadKey(plan.Environment), ModRevision: headRevision}})
	if err != nil {
		return zero, err
	}
	return ManagedPostgresConfigurationRead{
		Header:     header,
		Reference:  reference,
		Descriptor: descriptor,
		Record:     record,
		Conditions: conditions,
	}, nil
}

func (repository *Repository) managedPostgresConfigurationGrant(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, now time.Time,
) (executionplan.BoundBackingChange, []keyvalue.Condition, error) {
	var zero executionplan.BoundBackingChange
	plan, attempt := loaded.state.Plan, loaded.view.Attempt.Attempt
	if plan.Mode != change.Managed {
		return zero, nil, invalidManagedPostgresConfigurationRead()
	}
	if plan.Operation == change.ChangeRuntime {
		cutover, err := repository.managedPostgresCutoverConfigurationGuards(ctx, ref, revision, loaded, now)
		if err != nil {
			return zero, nil, err
		}
		runtime, inputs, err := repository.readPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
		if err != nil {
			return zero, nil, err
		}
		authority, approval, endpoint, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return zero, nil, err
		}
		guards, err := JoinPostgresCredentialReadConditions(cutover, inputs, []keyvalue.Condition{endpoint})
		return executionplan.BoundBackingChange{
			Attempt: attempt, Plan: plan, Runtime: runtime, ManagedEndpoint: &authority, ManagedEndpointInput: approval,
		}, guards, err
	}
	dormant, err := repository.PrepareManagedPostgresDormantCandidateDispatch(
		ctx,
		ref,
		revision,
		loaded.stateRevision,
		nil,
		now,
	)
	if err != nil {
		return zero, nil, err
	}
	if !dormant.Absent || len(dormant.Change.Mutations) != 0 {
		return zero, nil, invalidManagedPostgresConfigurationRead()
	}
	inputs, guards, err := repository.readManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, nil, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		dormant.Authority,
		dormant.AuthorityInput,
		ref.Executor.HostID,
		inputs.Runtime,
	)
	if err != nil {
		return zero, nil, err
	}
	guards, err = JoinPostgresCredentialReadConditions(dormant.Change.Conditions, guards)
	return executionplan.BoundBackingChange{
		Attempt: attempt, Plan: plan, Runtime: runtime, ManagedEndpoint: &dormant.Authority, ManagedEndpointInput: dormant.AuthorityInput,
	}, guards, err
}

// Private standby cleanup may retire every resource before cutover. Release the
// serving file only under the verified standby's FenceOriginal grant and before
// any writer disconnect admission. Interrupted cutover retains that candidate.
func (repository *Repository) managedPostgresCutoverConfigurationGuards(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	now time.Time,
) ([]keyvalue.Condition, error) {
	pending, checkpoint := loaded.state.Cutover.Pending, loaded.view.Checkpoint.Record
	if pending == nil || pending.Step != change.FenceOriginal || pending.Sequence != 2 ||
		checkpoint == nil || checkpoint.Sequence != 3 || now.Before(checkpoint.RecordedAt) {
		return nil, invalidManagedPostgresConfigurationRead()
	}
	parent, err := repository.PrepareGrant(ctx, ref, revision, pending.Sequence, now)
	if err != nil {
		return nil, err
	}
	if parent.ReplayRevision != loaded.stateRevision || parent.Effect != *pending || len(parent.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(parent.Change.Mutations)
		return nil, invalidManagedPostgresConfigurationRead()
	}
	standby, err := repository.readPostgresReplicationVerifiedStandby(ctx, ref, loaded, now)
	if err != nil {
		return nil, err
	}
	return JoinPostgresCredentialReadConditions(parent.Change.Conditions, standby.Conditions,
		[]keyvalue.Condition{{Key: postgresReplicationWriterFenceKey(ref.WorkID)}, {Key: ReceiptKey(ref.WorkID, 2)}})
}

func selectManagedPostgresConfiguration(snapshot runtimeconfiguration.Snapshot, header entrymaterialization.Header,
	descriptor *agentpb.MaterializeFile,
) (taskmaterialization.Record, error) {
	var selected taskmaterialization.Record
	if snapshot.EnvironmentID != header.EnvironmentID() || snapshot.Generation >= header.Generation() {
		return selected, invalidManagedPostgresConfigurationRead()
	}
	for _, record := range snapshot.Files {
		if record.MaterializationID != descriptor.GetMaterializationId() {
			continue
		}
		if selected.MaterializationID != "" || !matchesManagedPostgresConfiguration(record, header) {
			return taskmaterialization.Record{}, invalidManagedPostgresConfigurationRead()
		}
		selected = record
	}
	if selected.MaterializationID == "" {
		return selected, invalidManagedPostgresConfigurationRead()
	}
	selected.StepID = header.StepID()
	selected.ServiceID, selected.ServiceName, selected.Destination = header.ServiceID(), header.ServiceName(), header.Destination()
	if err := taskmaterialization.ValidateRecord(selected, header.Generation()); err != nil {
		return taskmaterialization.Record{}, err
	}
	return selected, nil
}

func matchesManagedPostgresConfiguration(record taskmaterialization.Record, header entrymaterialization.Header) bool {
	digest := header.Digest()
	return record.EnvironmentID == header.EnvironmentID() && record.ServiceID != header.ServiceID() &&
		executionplan.IsManagedPostgresGeneratedEnvironmentSource(record) &&
		record.UID == header.UID() && record.GID == header.GID() && record.Mode == uint32(header.Mode()) &&
		record.Length == header.Length() && record.SHA256 == hex.EncodeToString(digest[:])
}

func invalidManagedPostgresConfigurationRead() error {
	return conflict(
		"Managed PostgreSQL configuration requires the reviewed protected source and exact pending candidate grant",
	)
}
