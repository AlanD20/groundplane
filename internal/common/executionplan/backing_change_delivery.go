package executionplan

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumBackingChangePlanBytes = 16 * 1024
const maximumBackingChangeEffectBytes = 4 * 1024
const maximumBackingChangeProgressBytes = 32 * 1024

type BoundBackingChange struct {
	Attempt      workexecution.Attempt
	Plan         backingchange.Plan
	Artifact     *agentpb.BackupInstanceRestoreArtifact
	Runtime      *agentpb.BackingInstanceRuntime
	Prior        *backingchange.DirectPredecessor
	PriorAbsence *backingchange.DirectPredecessorAbsence
	// Cutover and its pending revision describe committed progress. A new
	// exchange for the exact pending effect is required before acting on it.
	Cutover                         backingchange.Cutover
	PendingGrantRevision            int64
	VerifiedPostgresCandidate       *DormantBackingCandidate
	StartedPostgresCandidate        *StartedBackingPostgresCandidate
	StartedPostgresDispatchRevision int64
	VerifiedMySQLStarted            *BoundMySQLStartedAssignment
	ManagedEndpoint                 *backingchange.ManagedEndpointAuthority
	ManagedEndpointInput            workexecution.Input
	ManagedPredecessor              *backingchange.ManagedPostgresTopology
	ManagedPredecessorAbsence       *backingchange.ManagedPostgresPredecessorAbsence
}

type BackingInstancePriorProof struct {
	Runtime *backingchange.DirectPredecessor
	Absence *backingchange.DirectPredecessorAbsence
}

// ManagedPostgresPriorTopology is the sealed installation lineage. Its
// primary may have been positively observed absent and cannot then be used
// as a target for runtime effects.
func (bound BoundBackingChange) ManagedPostgresPriorTopology() *backingchange.ManagedPostgresTopology {
	if bound.ManagedPredecessorAbsence != nil {
		return &bound.ManagedPredecessorAbsence.Topology
	}
	return bound.ManagedPredecessor
}

func CaptureBackingChangePlan(plan backingchange.Plan) ([]byte, workexecution.Input, error) {
	encoded, err := plan.Canonical()
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	if len(encoded) > maximumBackingChangePlanBytes {
		return nil, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return encoded, instanceRestoreArtifactReference(plan.ID, encoded), nil
}

func OpenBackingChangeAssignment(
	message *agentpb.BackingChangeAssignment,
	identity workexecution.Identity,
) (BoundBackingChange, error) {
	var zero BoundBackingChange
	if message == nil || RejectUnknown(message) != nil || len(message.GetPostgresRollback()) != 0 ||
		len(
			message.GetManagedPostgresRollback(),
		) != 0 || message.GetPostgresRuntimeChange() != nil || len(message.GetPlan()) == 0 ||
		len(
			message.GetPlan(),
		) > maximumBackingChangePlanBytes || len(message.GetRestoreArtifact()) > maximumInstanceRestoreArtifactBytes ||
		len(
			message.GetRuntimeInput(),
		) > MaximumPlanBytes || len(message.GetPriorRuntimeInput()) > maximumBackingPredecessorBytes ||
		len(message.GetPriorAbsenceInput()) > MaximumManagedPostgresPredecessorAbsenceBytes {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(message.GetAttempt(), identity)
	if err != nil {
		return zero, err
	}
	var plan backingchange.Plan
	if attempt.Direction != workexecution.Forward || json.Unmarshal(message.GetPlan(), &plan) != nil ||
		(plan.Operation != backingchange.RestoreInstance && plan.Operation != backingchange.ReplaceWithDatabase) ||
		plan.Mode != backingchange.Managed && len(message.GetPriorAbsenceInput()) > maximumBackingPredecessorBytes {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, reference, err := CaptureBackingChangePlan(plan)
	if err != nil || reference != attempt.Input || !bytes.Equal(canonical, message.GetPlan()) {
		return zero, invalidBackingChangeDelivery()
	}
	cutover, err := openBackingChangeProgress(message.GetCutoverProgress(), plan, message.GetPendingGrantRevision())
	if err != nil {
		return zero, err
	}
	var managed *backingchange.ManagedEndpointAuthority
	var managedInput workexecution.Input
	if plan.Mode == backingchange.Managed {
		authority, reference, err := OpenManagedEndpointAuthority(plan, attempt.Executor.HostID,
			message.GetManagedEndpointAuthority(), message.GetManagedEndpointInput())
		if err != nil {
			return zero, err
		}
		managed, managedInput = &authority, reference
	} else if len(message.GetManagedEndpointAuthority()) != 0 || message.GetManagedEndpointInput() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	artifact, err := OpenBackupInstanceRestoreArtifact(message.GetRestoreArtifact(), *plan.RestoreArtifact)
	if err != nil {
		return zero, err
	}
	if err := ValidateBackupInstanceRestoreArtifactForPlan(plan, artifact); err != nil {
		return zero, err
	}
	logical := plan.Operation == backingchange.ReplaceWithDatabase
	if managed != nil {
		if (!logical && artifact.GetArchive().GetFormat() != agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1) ||
			message.GetVerifiedMysqlFinalData() != nil ||
			message.GetVerifiedMysqlStarted() != nil ||
			message.GetVerifiedMysqlEndpoint() != nil ||
			message.GetVerifiedMysqlServing() != nil {
			return zero, invalidBackingChangeDelivery()
		}
		runtime, err := OpenManagedPostgresPreparation(
			plan,
			*managed,
			managedInput,
			attempt.Executor.HostID,
			message.GetRuntimeInput(),
		)
		if err != nil {
			return zero, err
		}
		prior, err := OpenManagedPostgresRestorePrior(
			message.GetPriorRuntimeInput(),
			message.GetPriorAbsenceInput(),
			plan,
			*managed,
			runtime.GetCompose().GetAuthorizedVolumeDir(),
		)
		if err != nil {
			return zero, err
		}
		original := prior.Topology
		verified, err := openVerifiedPostgresAssignmentCandidate(
			message.GetVerifiedPostgresCandidate(),
			plan,
			runtime,
			cutover,
		)
		if err != nil {
			return zero, err
		}
		if verified != nil && (verified.ContainerID == original.Primary.ContainerID ||
			verified.DataDevice == original.PrimaryStorage.Device && verified.DataInode == original.PrimaryStorage.Inode) {
			return zero, invalidBackingChangeDelivery()
		}
		dispatchRevision := message.GetStartedPostgresDispatchRevision()
		started, err := openStartedPostgresAssignmentCandidate(message.GetStartedPostgresCandidate(), dispatchRevision,
			message.GetPendingGrantRevision(), plan, attempt, BackingInstancePriorProof{}, managed, cutover, verified)
		if err != nil {
			return zero, err
		}
		if started != nil &&
			(started.EndpointID == original.PrimaryEndpointID || started.EndpointID == original.ProxyUpstreamEndpointID) {
			return zero, invalidBackingChangeDelivery()
		}
		bound := BoundBackingChange{Attempt: attempt, Plan: plan, Artifact: artifact, Runtime: runtime,
			Cutover: cutover, PendingGrantRevision: message.GetPendingGrantRevision(),
			ManagedEndpoint: managed, ManagedEndpointInput: managedInput, ManagedPredecessorAbsence: prior.Absence,
			VerifiedPostgresCandidate: verified, StartedPostgresCandidate: started, StartedPostgresDispatchRevision: dispatchRevision}
		if prior.Absence == nil {
			bound.ManagedPredecessor = &original
		}
		return bound, nil
	}
	runtime, err := OpenBackingInstanceRuntime(message.GetRuntimeInput(), plan)
	if err != nil {
		return zero, err
	}
	if err := ValidateBackingInstanceRuntimeHost(runtime, attempt.Executor.HostID); err != nil {
		return zero, err
	}
	if logical &&
		(!backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) || runtime.GetMysqlRestoreTool() != nil) {
		return zero, invalidBackingChangeDelivery()
	}
	mysqlFinal := message.GetVerifiedMysqlFinalData()
	if (runtime.GetMysqlRestoreTool() != nil && len(cutover.Receipts) >= 3) != (mysqlFinal != nil) {
		return zero, invalidBackingChangeDelivery()
	}
	if mysqlFinal != nil {
		report, delivery := mysqlFinal.GetReport(), mysqlFinal.GetDelivery()
		receipt, err := DecodeMySQLFinalDataAck(mysqlFinal.GetAck(), report)
		if err != nil || receipt != cutover.Receipts[2] || !proto.Equal(delivery.GetScope(), report.GetScope()) ||
			!proto.Equal(report.GetScope().GetAttempt(), message.GetAttempt()) {
			return zero, invalidBackingChangeDelivery()
		}
	}
	mysqlStarted, err := openMySQLStartedAssignment(message, cutover, runtime.GetMysqlRestoreTool() != nil)
	if err != nil {
		return zero, err
	}
	if err := validateMySQLCommittedEndpoint(message, cutover, mysqlStarted); err != nil {
		return zero, err
	}
	if err := validateMySQLCommittedServing(message, plan, cutover, mysqlStarted); err != nil {
		return zero, err
	}
	prior, err := OpenBackingInstancePriorForRuntime(message.GetPriorRuntimeInput(), message.GetPriorAbsenceInput(),
		plan, attempt.Executor.HostID, runtime.GetCompose())
	if err != nil {
		return zero, err
	}
	if logical && (prior.Runtime == nil || prior.Runtime.Target.Engine != backingchange.Postgres) {
		return zero, invalidBackingChangeDelivery()
	}
	verified, err := openVerifiedPostgresAssignmentCandidate(
		message.GetVerifiedPostgresCandidate(),
		plan,
		runtime,
		cutover,
	)
	if err != nil {
		return zero, err
	}
	dispatchRevision := message.GetStartedPostgresDispatchRevision()
	started, err := openStartedPostgresAssignmentCandidate(message.GetStartedPostgresCandidate(), dispatchRevision,
		message.GetPendingGrantRevision(), plan, attempt, prior, nil, cutover, verified)
	if err != nil {
		return zero, err
	}
	return BoundBackingChange{
		Attempt: attempt, Plan: plan, Artifact: artifact, Runtime: runtime, Prior: prior.Runtime, PriorAbsence: prior.Absence,
		Cutover: cutover, PendingGrantRevision: message.GetPendingGrantRevision(),
		VerifiedPostgresCandidate: verified, StartedPostgresCandidate: started, StartedPostgresDispatchRevision: dispatchRevision,
		VerifiedMySQLStarted: mysqlStarted,
	}, nil
}

func openVerifiedPostgresAssignmentCandidate(wire *agentpb.BackingChangeDormantCandidate, plan backingchange.Plan,
	runtime *agentpb.BackingInstanceRuntime, cutover backingchange.Cutover,
) (*DormantBackingCandidate, error) {
	receipt, required := VerifiedPostgresAssignmentReceipt(runtime, cutover)
	if !required && wire == nil {
		return nil, nil
	}
	if !required {
		return nil, invalidBackingChangeDelivery()
	}
	observed, err := DecodeDormantBackingCandidate(wire)
	if err != nil {
		return nil, err
	}
	if err := ValidateVerifiedPostgresAssignmentCandidate(observed, plan, runtime, receipt); err != nil {
		return nil, err
	}
	return &observed, nil
}

// CaptureBackingChangeProgress encodes only the Controller's validated native
// snapshot. If it has an effect pending, its revision belongs to that grant.
func CaptureBackingChangeProgress(
	plan backingchange.Plan,
	cutover backingchange.Cutover,
	pendingGrantRevision int64,
) ([]byte, error) {
	if cutover.Pending == nil && pendingGrantRevision != 0 || cutover.Pending != nil && pendingGrantRevision <= 0 {
		return nil, invalidBackingChangeDelivery()
	}
	if err := cutover.Validate(plan); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(cutover)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	if len(encoded) > maximumBackingChangeProgressBytes {
		return nil, invalidBackingChangeDelivery()
	}
	return encoded, nil
}

func openBackingChangeProgress(
	encoded []byte,
	plan backingchange.Plan,
	pendingGrantRevision int64,
) (backingchange.Cutover, error) {
	var cutover backingchange.Cutover
	if len(encoded) == 0 || len(encoded) > maximumBackingChangeProgressBytes ||
		json.Unmarshal(encoded, &cutover) != nil {
		return backingchange.Cutover{}, invalidBackingChangeDelivery()
	}
	canonical, err := CaptureBackingChangeProgress(plan, cutover, pendingGrantRevision)
	if err != nil || !bytes.Equal(encoded, canonical) {
		return backingchange.Cutover{}, invalidBackingChangeDelivery()
	}
	return cutover, nil
}

// OpenBackingInstancePriorForRuntime verifies the selected predecessor branch
// and keeps its retained volume key separate from the candidate configuration.
// Host effects also check the proof against the Agent's configured volume root.
func OpenBackingInstancePriorForRuntime(
	runtimeInput, absenceInput []byte,
	plan backingchange.Plan,
	hostID string,
	candidate *agentpb.ComposeArtifact,
) (
	BackingInstancePriorProof, error,
) {
	var proof BackingInstancePriorProof
	var err error
	if plan.PriorRuntime != nil {
		if len(absenceInput) != 0 {
			return proof, invalidBackingChangeDelivery()
		}
		proof.Runtime, err = OpenBackingInstancePredecessorFromVolumeDirectory(
			runtimeInput,
			plan,
			hostID,
			candidate.GetAuthorizedVolumeDir(),
		)
	} else {
		proof.Absence, err = openBackingInstanceAbsenceFromVolumeDirectory(runtimeInput, absenceInput, plan, hostID, candidate.GetAuthorizedVolumeDir())
	}
	if err != nil {
		return BackingInstancePriorProof{}, err
	}
	priorKey := proof.volumeKey()
	if priorKey != "" && slices.ContainsFunc(candidate.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
		return volume.GetComposeName() == priorKey
	}) {
		return BackingInstancePriorProof{}, invalidBackingChangeDelivery()
	}
	return proof, nil
}

func (proof BackingInstancePriorProof) volumeKey() string {
	if proof.Runtime != nil {
		return proof.Runtime.Target.DataVolumeKey
	}
	if proof.Absence != nil && proof.Absence.RetainedVolume != nil {
		return proof.Absence.RetainedVolume.Key
	}
	return ""
}

func openBackingInstanceAbsenceFromVolumeDirectory(
	runtimeInput, absenceInput []byte,
	plan backingchange.Plan,
	hostID, authorityDir string,
) (
	*backingchange.DirectPredecessorAbsence, error,
) {
	root, err := backingInstanceVolumeRoot(plan, authorityDir)
	if err != nil || len(runtimeInput) != 0 {
		return nil, invalidBackingChangeDelivery()
	}
	absence, err := OpenBackingInstanceAbsence(absenceInput, plan, hostID, root)
	if err != nil {
		return nil, err
	}
	return &absence, nil
}

// OpenBackingInstancePredecessorFromVolumeDirectory checks assignment metadata
// against the already approved serving configuration or Controller-owned
// Environment directory. A host effect must separately open the same proof
// against the Agent's configured volume root.
func OpenBackingInstancePredecessorFromVolumeDirectory(
	encoded []byte,
	plan backingchange.Plan,
	hostID, authorityDir string,
) (
	*backingchange.DirectPredecessor, error,
) {
	volumeRoot, err := backingInstanceVolumeRoot(plan, authorityDir)
	if err != nil {
		return nil, err
	}
	proof, err := OpenBackingInstancePredecessor(encoded, plan, hostID, volumeRoot)
	if err != nil {
		return nil, err
	}
	return &proof, nil
}

func backingInstanceVolumeRoot(plan backingchange.Plan, directory string) (string, error) {
	root, found := strings.CutSuffix(directory, "/platform/"+plan.BackingProject+"/"+plan.Environment)
	if !found || environmentpath.ValidateRoot(root) != nil {
		return "", invalidBackingChangeDelivery()
	}
	return root, nil
}

func EncodeBackingChangeEffectGrant(
	attempt workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	replay bool,
) (
	*agentpb.BackingChangeEffectGrant, error,
) {
	if attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || effect.Plan != attempt.Input ||
		effect.Sequence == 0 || revision <= 0 {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(effect)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	if len(encoded) > maximumBackingChangeEffectBytes {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangeEffectGrant{
		Attempt:       identity,
		Effect:        encoded,
		GrantRevision: revision,
		Replay:        replay,
	}, nil
}

// OpenBackingChangeEffectGrant compares the complete effect to the next exact
// grant expected by the local resumable cutover. A replay returns the original
// revision and must be inspected before any attempt to act on it.
func OpenBackingChangeEffectGrant(grant *agentpb.BackingChangeEffectGrant, attempt workexecution.Attempt,
	expected backingchange.Effect,
) (int64, bool, error) {
	if grant == nil || RejectUnknown(grant) != nil || attempt.StartedAt == nil || grant.GetGrantRevision() <= 0 ||
		len(grant.GetEffect()) == 0 || len(grant.GetEffect()) > maximumBackingChangeEffectBytes ||
		expected.Sequence == 0 || expected.Plan != attempt.Input {
		return 0, false, invalidBackingChangeDelivery()
	}
	delivered, err := workexecution.DecodeAgentAttempt(grant.GetAttempt(), attempt.Executor)
	if err != nil || !workexecution.SameAssignment(delivered, attempt) {
		return 0, false, invalidBackingChangeDelivery()
	}
	encoded, err := json.Marshal(expected)
	if err != nil || !bytes.Equal(encoded, grant.GetEffect()) {
		return 0, false, invalidBackingChangeDelivery()
	}
	return grant.GetGrantRevision(), grant.GetReplay(), nil
}

func invalidBackingChangeDelivery() error {
	return errs.New(
		errs.KindStateConflict,
		"Backing Service change delivery differs from the exact approved Task or effect",
	)
}
