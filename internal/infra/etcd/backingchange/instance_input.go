package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InstanceInputs struct {
	Artifact           []byte                                              `json:"artifact"`
	Runtime            []byte                                              `json:"runtime"`
	PriorRuntime       []byte                                              `json:"prior_runtime,omitempty"`
	PriorAbsence       []byte                                              `json:"prior_absence,omitempty"`
	Access             []backupplanning.InstanceRestoreConsumer            `json:"access"`
	ReplacementCatalog *backupplanning.PostgresDatabaseReplacementEvidence `json:"replacement_catalog,omitempty"`
}

type PreparedInstanceGrant struct {
	PreparedGrant
	Inputs InstanceInputs
}

func InstanceInputsKey(workID string) string {
	return "/v1/runtime/backing-change/" + workID + "/instance-inputs"
}

// InstanceConsumerReference binds the sorted closure to the reviewed Plan.
// The capture contains encrypted-record references only, never secret values.
func InstanceConsumerReference(
	id string,
	access []backupplanning.InstanceRestoreConsumer,
) (workexecution.Input, error) {
	if access == nil {
		access = []backupplanning.InstanceRestoreConsumer{}
	}
	previous := ""
	for _, consumer := range access {
		if consumer.AttachID <= previous {
			return workexecution.Input{}, conflict("instance restore consumer closure is not uniquely ordered")
		}
		previous = consumer.AttachID
	}
	encoded, err := json.Marshal(access)
	if err != nil {
		return workexecution.Input{}, err
	}
	digest := sha256.Sum256(encoded)
	ref := workexecution.Input{ID: id, SHA256: hex.EncodeToString(digest[:])}
	return ref, ref.Validate()
}

// PrepareInstanceInputs publishes the exact parts consumed by the Agent. It
// must be joined to the native item and lock publication in one transaction.
func PrepareInstanceInputs(item workexecution.Item, plan change.Plan, selected backupplanning.InstanceRestoreSelection,
	runtime, priorRuntime, priorAbsence []byte,
) (workqueue.Change, error) {
	reference, err := plan.Reference()
	if err != nil {
		return workqueue.Change{}, err
	}
	if item.Validate() != nil || item.Operation != workexecution.BackingChange || item.TargetID != plan.Service ||
		item.Input == nil || *item.Input != reference || plan.Operation != change.RestoreInstance ||
		selected.Owner.ProjectID != plan.BackingProject || selected.Owner.EnvironmentID != plan.Environment ||
		selected.Owner.ServiceID != plan.Service || selected.Point.Record.ID != plan.RecoveryPoint ||
		selected.Point.Revision != selected.Artifact.GetPointModRevision() {
		return workqueue.Change{}, conflict("instance restore input differs from its owned Task and review")
	}
	artifact, ref, err := executionplan.CaptureBackupInstanceRestoreArtifact(plan.RestoreArtifact.ID, selected.Artifact)
	if err != nil {
		return workqueue.Change{}, err
	}
	if ref != *plan.RestoreArtifact {
		return workqueue.Change{}, conflict("instance Recovery Point artifact changed since review")
	}
	inputs := InstanceInputs{
		Artifact:     artifact,
		Runtime:      runtime,
		PriorRuntime: priorRuntime,
		PriorAbsence: priorAbsence,
		Access:       selected.Consumers,
	}
	instance, predecessor, err := inputs.validate(plan, item.Placement.HostID)
	if err != nil {
		return workqueue.Change{}, err
	}
	owner := selected.Owner
	if instance.GetCompose().GetAuthorizedVolumeDir() != owner.Environment.VolumeDir ||
		predecessor.Runtime != nil && (predecessor.Runtime.ConsumerNetworkID != owner.BackingNetworkID ||
			string(predecessor.Runtime.Target.Engine) != owner.Adapter || predecessor.Runtime.ServingRevision > owner.ReadRevision) ||
		predecessor.Absence != nil && (predecessor.Absence.ConsumerNetworkID != owner.BackingNetworkID ||
			predecessor.Absence.RetainedVolume != nil && !owner.OwnsRetainedVolume(predecessor.Absence.RetainedVolume.ID, predecessor.Absence.RetainedVolume.Key)) {
		return workqueue.Change{}, conflict(
			"instance restore runtime or predecessor does not match the owned Backing Service storage and network",
		)
	}
	return encodeInstanceInputChange(item.ID, inputs)
}

func encodeInstanceInputChange(workID string, inputs InstanceInputs) (workqueue.Change, error) {
	value, err := json.Marshal(inputs)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := InstanceInputsKey(workID)
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}}, nil
}

func (repository *Repository) ReadInstanceInputs(ctx context.Context, ref AttemptRef, revision int64) (
	InstanceInputs, keyvalue.Condition, error,
) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return InstanceInputs{}, keyvalue.Condition{}, err
	}
	return repository.readInstanceInputs(ctx, ref, revision, loaded)
}

func (repository *Repository) readInstanceInputs(ctx context.Context, ref AttemptRef, revision int64, loaded snapshot) (
	InstanceInputs, keyvalue.Condition, error,
) {
	key := InstanceInputsKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return InstanceInputs{}, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] == nil || values[0].Key != key || values[0].Version != 1 ||
		values[0].ModRevision <= 0 || values[0].ModRevision > loaded.stateRevision {
		return InstanceInputs{}, keyvalue.Condition{}, conflict("instance restore execution input is unavailable")
	}
	var inputs InstanceInputs
	if err := json.Unmarshal(values[0].Value, &inputs); err != nil {
		return InstanceInputs{}, keyvalue.Condition{}, conflict("instance restore execution input is invalid")
	}
	canonical, err := json.Marshal(inputs)
	if err != nil || !bytes.Equal(canonical, values[0].Value) {
		return InstanceInputs{}, keyvalue.Condition{}, conflict("instance restore execution input is not canonical")
	}
	if _, _, err := inputs.validate(loaded.state.Plan, ref.Executor.HostID); err != nil {
		return InstanceInputs{}, keyvalue.Condition{}, err
	}
	return inputs, keyvalue.Condition{Key: key, ModRevision: values[0].ModRevision}, nil
}

// PrepareInstanceGrant gives the delivery owner both the exact effect and its
// sealed inputs. Delivery starts only after Change is committed (or checked
// for exact replay) with any authenticated session conditions.
func (repository *Repository) PrepareInstanceGrant(ctx context.Context, ref AttemptRef, revision int64,
	sequence uint64, at time.Time,
) (_ PreparedInstanceGrant, resultErr error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PreparedInstanceGrant{}, err
	}
	inputs, inputGuards, err := repository.readInstanceGrantInputs(ctx, ref, revision, loaded, sequence)
	if err != nil {
		return PreparedInstanceGrant{}, err
	}
	defer func() {
		if resultErr != nil {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	grant, err := repository.PrepareGrant(ctx, ref, revision, sequence, at)
	if err != nil {
		return PreparedInstanceGrant{}, err
	}
	grant.Change.Conditions, err = JoinPostgresCredentialReadConditions(grant.Change.Conditions, inputGuards)
	if err != nil {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return PreparedInstanceGrant{}, err
	}
	prepared := PreparedInstanceGrant{PreparedGrant: grant, Inputs: inputs}
	connectedMySQL := false
	if loaded.state.Plan.Mode == change.Direct && len(inputs.Access) != 0 && sequence >= 2 && sequence <= 5 {
		runtime, prior, err := inputs.validate(loaded.state.Plan, ref.Executor.HostID)
		if err != nil {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return PreparedInstanceGrant{}, err
		}
		connectedMySQL = runtime.GetMysqlRestoreTool() != nil
		if connectedMySQL {
			if prior.Runtime != nil && prior.Runtime.Target.Engine != change.MySQL ||
				prior.Runtime == nil && (prior.Absence == nil || prior.Absence.ConsumerDockerID == "") {
				keyvalue.ClearMutationValues(prepared.Change.Mutations)
				return PreparedInstanceGrant{}, conflict(
					"connected MySQL restore requires the exact reviewed predecessor runtime",
				)
			}
			access, err := repository.readMySQLCommittedCandidateAccess(ctx, ref, loaded, inputs, at)
			if err == nil {
				prepared.Change.Conditions, err = JoinPostgresCredentialReadConditions(
					prepared.Change.Conditions,
					access.Conditions,
				)
			}
			if err != nil {
				keyvalue.ClearMutationValues(prepared.Change.Mutations)
				return PreparedInstanceGrant{}, err
			}
		}
	}
	if grant.Effect.Step == change.FenceOriginal && !connectedMySQL &&
		(loaded.state.Plan.Mode == change.Managed || len(inputs.Access) != 0) {
		guards, err := repository.RequireVerifiedPostgresPreFenceAccess(ctx, ref, revision, grant, at)
		if err != nil {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return PreparedInstanceGrant{}, err
		}
		prepared.Change.Conditions, err = JoinPostgresCredentialReadConditions(prepared.Change.Conditions, guards)
		if err != nil {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return PreparedInstanceGrant{}, err
		}
	}
	if grant.Effect.Step != change.VerifyCandidate {
		return prepared, nil
	}
	index, err := repository.PrepareInstanceRestoreSourceIndex(ctx, ref, revision, prepared)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return PreparedInstanceGrant{}, err
	}
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, index.Conditions)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		keyvalue.ClearMutationValues(index.Mutations)
		return PreparedInstanceGrant{}, err
	}
	prepared.Change.Mutations = append(prepared.Change.Mutations, index.Mutations...)
	return prepared, nil
}

func (repository *Repository) readInstanceGrantInputs(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	sequence uint64,
) (InstanceInputs, []keyvalue.Condition, error) {
	if loaded.state.Plan.Mode == change.Managed {
		cutover := loaded.state.Cutover
		switch {
		case sequence == 1 && len(cutover.Receipts) == 0 &&
			(cutover.Pending == nil || cutover.Pending.Step == change.VerifyCandidate):
			return repository.readManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
		case sequence >= 2 && sequence <= 6 && sequence == uint64(len(cutover.Receipts))+1:
			_, candidate, err := repository.readManagedPostgresVerifiedCandidate(ctx, ref, revision, loaded)
			if err != nil {
				return InstanceInputs{}, nil, err
			}
			guards := candidate.Change.Conditions
			if sequence >= 3 {
				fence, err := repository.readPostgresRestoreFenceProof(ctx, ref, revision, cutover.Receipts[1])
				if err != nil {
					return InstanceInputs{}, nil, err
				}
				guards, err = keyvalue.MergeExactGuards(guards, fence)
				if err != nil {
					return InstanceInputs{}, nil, err
				}
			}
			if sequence >= 4 {
				_, _, finalData, err := readPostgresRestoreEvidence[storedPostgresFinalData](
					ctx,
					repository,
					ref,
					revision,
					cutover.Receipts[2],
					postgresFinalDataKey(ref.WorkID),
					postgresFinalDataKind,
				)
				if err != nil {
					return InstanceInputs{}, nil, err
				}
				guards, err = keyvalue.MergeExactGuards(guards, finalData)
				if err != nil {
					return InstanceInputs{}, nil, err
				}
			}
			inputs, inputsGuards, err := repository.readManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
			if err != nil {
				return InstanceInputs{}, nil, err
			}
			guards, err = keyvalue.MergeExactGuards(guards, inputsGuards)
			if err != nil {
				clearInterruptedPostgresServingInputs(inputs)
				return InstanceInputs{}, nil, err
			}
			if sequence >= 5 {
				routing, err := repository.readManagedPostgresSwitchAuthority(ctx, ref, revision, loaded, inputs)
				if err != nil {
					clearInterruptedPostgresServingInputs(inputs)
					return InstanceInputs{}, nil, err
				}
				guards, err = JoinPostgresCredentialReadConditions(guards, routing)
				if err != nil {
					clearInterruptedPostgresServingInputs(inputs)
					return InstanceInputs{}, nil, err
				}
			}
			if sequence == 6 {
				_, endpointGuards, err := repository.readManagedPostgresServingEndpoint(ctx, ref, revision, loaded)
				if err != nil {
					clearInterruptedPostgresServingInputs(inputs)
					return InstanceInputs{}, nil, err
				}
				guards, err = JoinPostgresCredentialReadConditions(guards, endpointGuards)
				if err != nil {
					clearInterruptedPostgresServingInputs(inputs)
					return InstanceInputs{}, nil, err
				}
			}
			return inputs, guards, nil
		default:
			return InstanceInputs{}, nil, conflict(
				"Managed PostgreSQL instance grants require private candidate verification before fencing",
			)
		}
	}
	inputs, guard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return InstanceInputs{}, nil, err
	}
	return inputs, []keyvalue.Condition{guard}, nil
}

// ConfirmGrantReplay checks the saved grant and current authority at a fresh
// fixed revision without writing or assigning a new grant revision.
func (repository *Repository) ConfirmGrantReplay(ctx context.Context, conditions []keyvalue.Condition) error {
	if _, handled, err := repository.CommitPostgresRollbackCheckpoint(ctx, workqueue.Change{Conditions: conditions}, 0, 0); handled {
		return err
	}
	return repository.confirmGrantReplay(ctx, conditions, keyvalue.MaximumOperations)
}

func (repository *Repository) confirmGrantReplay(
	ctx context.Context,
	conditions []keyvalue.Condition,
	limit int,
) error {
	if len(conditions) == 0 || len(conditions) > limit {
		return conflict("instance restore grant replay has an invalid compare set")
	}
	keys := make([]string, len(conditions))
	for index, condition := range conditions {
		if condition.Key == "" || condition.ModRevision < 0 || condition.Prefix {
			return conflict("instance restore grant replay requires exact comparisons")
		}
		keys[index] = condition.Key
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys})
	if err != nil {
		return err
	}
	if read == nil || read.ReadRevision <= 0 || len(read.Values) != len(keys) {
		return conflict("instance restore grant replay read is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	for index, condition := range conditions {
		if !keyvalue.ConditionMatchesRead(condition, read.Values[index]) {
			return conflict("instance restore grant changed before replay")
		}
	}
	return nil
}

func (repository *Repository) PrepareInstanceStart(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (workqueue.Change, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !loaded.view.CurrentExecutor || !loaded.view.ActiveAttempt || loaded.view.Attempt.Attempt.StartedAt != nil ||
		loaded.view.Work.Item.Item.Phase != workexecution.Assigned || loaded.state.Cutover.Pending != nil ||
		len(loaded.state.Cutover.Receipts) != 0 {
		return workqueue.Change{}, conflict("instance restore Start does not belong to an unstarted active assignment")
	}
	inputs, err := repository.readInstanceStartInputGuards(ctx, ref, revision, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	if loaded.state.Plan.Operation == change.ReplaceWithDatabase {
		key := workqueue.ExecutorKey(ref.Executor)
		rows, err := repository.readExact(ctx, revision, key)
		if err != nil {
			return workqueue.Change{}, err
		}
		defer keyvalue.ClearValues(rows)
		executor, err := openPostgresCleanupExecutor(rows[0], key, loaded.view.ExecutorRevision, ref.Executor)
		if err != nil || !executor.BackingPostgresLogicalInterruption {
			return workqueue.Change{}, conflict("logical PostgreSQL restore Start requires its current capable Agent")
		}
		inputs = append(inputs, keyvalue.Condition{Key: key, ModRevision: loaded.view.ExecutorRevision})
	}
	locks, committed, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	reservations, err := repository.readReservations(ctx, loaded, committed)
	if err != nil {
		return workqueue.Change{}, err
	}
	guards := append(loaded.guards(ref), inputs...)
	guards = append(guards, locks...)
	guards = append(guards, reservations...)
	guards, err = keyvalue.MergeExactGuards(guards, loaded.state.OwnerConditions)
	return workqueue.Change{Conditions: guards}, err
}

func (repository *Repository) readInstanceStartInputGuards(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	[]keyvalue.Condition, error,
) {
	if loaded.state.Plan.Mode == change.Managed {
		inputs, guards, err := repository.readManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
		clearInterruptedPostgresServingInputs(inputs)
		if err != nil {
			return nil, err
		}
		installed, err := repository.readCurrentManagedRestoreInstallation(ctx, ref, loaded)
		if err != nil {
			return nil, err
		}
		ready, err := repository.requirePostgresRestoreAgent(ctx, ref.Executor.HostID, revision, true)
		if err != nil {
			return nil, err
		}
		if ready.ModRevision != loaded.view.ExecutorRevision {
			return nil, conflict("Managed PostgreSQL restore Start does not match the current Agent")
		}
		return keyvalue.MergeExactGuards(guards, append(installed, ready))
	}
	inputs, guard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return nil, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(
		inputs.Artifact,
		*loaded.state.Plan.RestoreArtifact,
	)
	if err != nil {
		return nil, err
	}
	if artifact.GetArchive().
		GetFormat() !=
		agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 {
		return []keyvalue.Condition{guard}, nil
	}
	if !matchesInstanceRestoreConsumerScope(loaded.view.Work.Item.Item, loaded.state, inputs) {
		return nil, conflict("Direct MySQL Start differs from its reviewed consumer closure")
	}
	keys := []string{GrantKey(ref.WorkID, 1), mysqlServingPublicationKey(ref.WorkID)}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] != nil || values[1] != nil {
		return nil, conflict("Direct MySQL Start requires an unchanged pre-effect ledger")
	}
	prerequisites, err := repository.readDirectMySQLAdmissionGuards(ctx, loaded, inputs, ref.Executor.HostID)
	if err != nil {
		return nil, err
	}
	return append(prerequisites, guard, keyvalue.Condition{Key: keys[0]}, keyvalue.Condition{Key: keys[1]}), nil
}

func (inputs InstanceInputs) validate(
	plan change.Plan,
	hostID string,
) (*agentpb.BackingInstanceRuntime, executionplan.BackingInstancePriorProof, error) {
	var noPrior executionplan.BackingInstancePriorProof
	if (plan.Operation != change.RestoreInstance && plan.Operation != change.ReplaceWithDatabase) ||
		plan.Validate() != nil {
		return nil, noPrior, conflict("instance restore requires its approved native plan")
	}
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(inputs.Artifact, *plan.RestoreArtifact)
	if err != nil {
		return nil, noPrior, err
	}
	if artifact.GetBackingProjectId() != plan.BackingProject || artifact.GetEnvironmentId() != plan.Environment ||
		artifact.GetBackingServiceId() != plan.Service || artifact.GetPointId() != plan.RecoveryPoint {
		return nil, noPrior, conflict("instance restore artifact does not belong to the approved plan")
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, plan)
	if err != nil {
		return nil, noPrior, err
	}
	if err := executionplan.ValidateBackingInstanceRuntimeHost(runtime, hostID); err != nil {
		return nil, noPrior, err
	}
	if plan.Operation == change.ReplaceWithDatabase {
		if err := validateDatabaseReplacementInput(plan, artifact, runtime, inputs.Access); err != nil {
			return nil, noPrior, err
		}
	} else {
		access, err := InstanceConsumerReference(plan.Consumers.ID, inputs.Access)
		if err != nil || access != plan.Consumers || artifact.GetPostgresLogicalReplacement() != nil || inputs.ReplacementCatalog != nil {
			return nil, noPrior, conflict("instance restore consumer closure or archive format changed since review")
		}
	}
	format, image := artifact.GetArchive().GetFormat(), runtime.GetImageReference()
	if format == agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 &&
		!backingcatalog.ValidImage("postgres", "16", image) ||
		format == agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 &&
			!backingcatalog.ValidImage("mysql", "8.4", image) {
		return nil, noPrior, conflict("approved instance runtime cannot recover this database engine format")
	}
	prior, err := executionplan.OpenBackingInstancePriorForRuntime(
		inputs.PriorRuntime,
		inputs.PriorAbsence,
		plan,
		hostID,
		runtime.GetCompose(),
	)
	if err != nil {
		return nil, noPrior, err
	}
	if plan.Operation == change.ReplaceWithDatabase {
		if err := validateDatabaseReplacementCatalog(plan, prior.Runtime, inputs.ReplacementCatalog); err != nil {
			return nil, noPrior, err
		}
	}
	return runtime, prior, nil
}
