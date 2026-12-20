package environmentprojection

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const BackingMySQLRestoreWitnessKind = "backing-change-mysql-verify-serving"

type BackingMySQLRestoreAttempt struct {
	TaskID    string                 `json:"task_id"`
	WorkID    string                 `json:"work_id"`
	AttemptID string                 `json:"attempt_id"`
	Executor  workexecution.Identity `json:"executor"`
}

type BackingMySQLServingRequest struct {
	Grant               backingchange.Effect `json:"grant"`
	GrantRevision       int64                `json:"grant_revision"`
	ObservedAt          time.Time            `json:"observed_at"`
	ServerVersion       string               `json:"server_version"`
	ServerUUID          string               `json:"server_uuid"`
	Source              workexecution.Input  `json:"source"`
	Consumers           workexecution.Input  `json:"consumers"`
	AccessProofRevision int64                `json:"access_proof_revision,omitempty"`
}

// BackingMySQLRestoreWitness is the native VerifyServing record. The applied
// projection retains it under the same receipt digest as the ledger.
type BackingMySQLRestoreWitness struct {
	Attempt  BackingMySQLRestoreAttempt `json:"attempt"`
	Request  BackingMySQLServingRequest `json:"request"`
	Recovery string                     `json:"recovery,omitempty"`
}

type BackingMySQLRestoreRuntimeReceipt struct {
	Plan      backingchange.Plan                    `json:"plan"`
	Cutover   backingchange.Cutover                 `json:"cutover"`
	Witness   BackingMySQLRestoreWitness            `json:"witness"`
	Runtime   []byte                                `json:"runtime"`
	Candidate executionplan.DormantBackingCandidate `json:"candidate"`
}

func selectBackingMySQLRestoreRuntime(
	source BackingRuntimeReceipt,
	encodedArtifact []byte,
) (*agentpb.ComposeArtifact, *agentpb.ComposeService, error) {
	proof, attempt, checkpoint := source.MySQLRestore, source.Attempt, source.Checkpoint
	if proof == nil || source.Adapter != string(backingchange.MySQL) || source.ManagedReleaseSHA256 != "" ||
		backingRuntimeKinds(source) != 1 || !workloadimage.LocalIDValid(source.LocalImageID) ||
		attempt.Validate() != nil || attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil || attempt.FinishedAt == nil || attempt.Result == nil || attempt.Outcome != workexecution.Succeeded ||
		!source.AcknowledgedAt.Equal(
			*attempt.FinishedAt,
		) || checkpoint.AttemptID != attempt.ID || checkpoint.Sequence != 12 ||
		checkpoint.RecordedAt.Before(*attempt.StartedAt) || checkpoint.RecordedAt.After(source.AcknowledgedAt) ||
		proof.Plan.Mode != backingchange.Direct || proof.Plan.Operation != backingchange.RestoreInstance ||
		proof.Plan.Service != source.ServiceID || proof.Cutover.Plan != attempt.Input ||
		proof.Cutover.Validate(proof.Plan) != nil || proof.Cutover.Pending != nil || len(proof.Cutover.Receipts) != 6 {
		return nil, nil, invalidBackingRuntime()
	}
	if err := validateBackingMySQLRestoreWitness(*proof, attempt, checkpoint); err != nil {
		return nil, nil, err
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(proof.Runtime, proof.Plan)
	if err != nil || runtime.GetMysqlRestoreTool() == nil ||
		executionplan.ValidateBackingInstanceRuntimeHost(runtime, attempt.Executor.HostID) != nil ||
		executionplan.ValidateVerifiedMySQLCandidate(
			proof.Candidate,
			proof.Plan,
			runtime,
			proof.Cutover.Receipts[0],
		) != nil ||
		runtime.GetRenderGeneration() != source.RenderGeneration ||
		"sha256:"+hex.EncodeToString(runtime.GetLocalImageIdSha256()) != source.LocalImageID {
		return nil, nil, invalidBackingRuntime()
	}
	artifact := runtime.GetCompose()
	selected, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	artifactDigest := sha256.Sum256(encodedArtifact)
	if err != nil || !bytes.Equal(selected, encodedArtifact) ||
		hex.EncodeToString(artifactDigest[:]) != source.ArtifactSHA256 {
		return nil, nil, invalidBackingRuntime()
	}
	workload, err := backingruntimefact.Workload(artifact, source.ServiceID, proof.Plan.ID, source.RenderGeneration)
	if err != nil {
		return nil, nil, err
	}
	return artifact, workload, nil
}

func validateBackingMySQLRestoreWitness(
	proof BackingMySQLRestoreRuntimeReceipt,
	attempt workexecution.Attempt,
	checkpoint workexecution.Checkpoint,
) error {
	witness, serving := proof.Witness, proof.Cutover.Receipts[5]
	request := witness.Request
	if witness.Attempt != (BackingMySQLRestoreAttempt{TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, AttemptID: attempt.ID, Executor: attempt.Executor}) ||
		request.Grant != serving.Effect ||
		request.GrantRevision <= 0 ||
		request.ObservedAt.Before(*attempt.StartedAt) ||
		request.ObservedAt.After(checkpoint.RecordedAt) ||
		request.ServerVersion != strings.TrimSpace(request.ServerVersion) ||
		mysql84protocol.ValidateObservedServerVersion(request.ServerVersion) != nil ||
		!mysql84protocol.ValidInstanceUUID(request.ServerUUID) ||
		request.Source != *proof.Plan.RestoreArtifact ||
		request.Consumers != proof.Plan.Consumers {
		return invalidBackingRuntime()
	}
	if witness.Recovery != "" {
		if _, _, err := OpenBackingMySQLRestoreRecovery(witness, attempt); err != nil {
			return err
		}
	} else if !request.ObservedAt.Before(attempt.Deadline) {
		return invalidBackingRuntime()
	}
	wire, err := recordcodec.Encode(BackingMySQLRestoreWitnessKind, witness)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(wire)
	if serving.Proof.ID != attempt.Input.ID || serving.Proof.SHA256 != hex.EncodeToString(digest[:]) ||
		*attempt.Result != serving.Proof || checkpoint.Evidence.Validate() != nil || checkpoint.Evidence.ID != attempt.Input.ID {
		return invalidBackingRuntime()
	}
	return nil
}

// OpenBackingMySQLRestoreRecovery reopens the exact replacement report that
// was committed in the VerifyServing witness. No lease is renewed by this read.
func OpenBackingMySQLRestoreRecovery(witness BackingMySQLRestoreWitness, attempt workexecution.Attempt,
) (*agentpb.BackingChangeMySQLServingReport, executionplan.MySQLVerifyServingReadbackScope, error) {
	wire, scope, err := DecodeBackingMySQLRestoreRecovery(witness)
	if err != nil || attempt.StartedAt == nil || !workexecution.SameAssignment(attempt, scope.Forward) ||
		!scope.Forward.StartedAt.Equal(*attempt.StartedAt) {
		return nil, executionplan.MySQLVerifyServingReadbackScope{}, invalidBackingRuntime()
	}
	return wire, scope, nil
}

func DecodeBackingMySQLRestoreRecovery(witness BackingMySQLRestoreWitness,
) (*agentpb.BackingChangeMySQLServingReport, executionplan.MySQLVerifyServingReadbackScope, error) {
	var zero executionplan.MySQLVerifyServingReadbackScope
	if witness.Recovery == "" || len(witness.Recovery) > 128*1024 {
		return nil, zero, invalidBackingRuntime()
	}
	raw, err := base64.RawStdEncoding.DecodeString(witness.Recovery)
	var wire agentpb.BackingChangeMySQLServingReport
	if err != nil || base64.RawStdEncoding.EncodeToString(raw) != witness.Recovery ||
		proto.Unmarshal(raw, &wire) != nil {
		return nil, zero, invalidBackingRuntime()
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&wire)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, zero, invalidBackingRuntime()
	}
	authority := wire.GetRecovered()
	actor := workexecution.Identity{Executor: workexecution.Agent, HostID: authority.GetReplacementHostId(),
		AgentID: authority.GetReplacementAgentId(), Generation: authority.GetReplacementGeneration()}
	scope, observation, err := executionplan.OpenMySQLVerifyServingReadbackReport(
		&agentpb.BackingChangeMySQLVerifyServingReadbackReport{Observed: &wire}, actor)
	attempt := scope.Forward
	if err != nil || witness.Attempt != (BackingMySQLRestoreAttempt{
		TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, AttemptID: attempt.ID, Executor: attempt.Executor,
	}) || witness.Request != BackingMySQLServingRequest(observation) {
		return nil, zero, invalidBackingRuntime()
	}
	return &wire, scope, nil
}
