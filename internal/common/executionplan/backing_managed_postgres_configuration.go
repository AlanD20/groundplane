package executionplan

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ManagedPostgresRestoreConfiguration selects the one captured generated
// candidate file and its stable materializer step. Its caller proves the
// active native grant before issuing access to plaintext.
func ManagedPostgresRestoreConfiguration(attempt workexecution.Attempt, bound BoundBackingChange) (
	entrymaterialization.Header, *agentpb.WorkConfigurationReference, *agentpb.MaterializeFile, error,
) {
	var zero entrymaterialization.Header
	plan, runtime := bound.Plan, bound.Runtime
	if attempt.Validate() != nil || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		attempt.Executor.Executor != workexecution.Agent || !workexecution.SameAssignment(attempt, bound.Attempt) ||
		plan.Mode != backingchange.Managed || bound.ManagedEndpoint == nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	authority := *bound.ManagedEndpoint
	expected, err := authority.Reference(plan)
	if err != nil || expected != bound.ManagedEndpointInput || attempt.Input != authority.Plan ||
		authority.HostID != attempt.Executor.HostID || !validManagedPostgresRuntime(plan, authority, runtime) {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	encoded, candidate, err := marshalBackingInstanceRuntime(plan.CandidateInput.ID, runtime)
	clear(encoded)
	if err != nil || candidate != plan.CandidateInput {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	stepID, err := ManagedPostgresRestoreConfigurationStepID(attempt.WorkItemID)
	if err != nil {
		return zero, nil, nil, err
	}
	file := runtime.GetFiles()[0]
	header, err := entrymaterialization.NewHeader(entrymaterialization.HeaderSpec{
		TaskID: attempt.TaskID, StepID: stepID, EnvironmentID: plan.Environment, Generation: runtime.GetRenderGeneration(),
		Destination: file.GetDestination(), ServiceID: file.GetServiceId(), ServiceName: file.GetServiceName(),
		OutputKind: entrymaterialization.OutputGeneratedEnv, UID: file.GetUid(), GID: file.GetGid(), Mode: entrymaterialization.Mode(file.GetMode()),
		Length: file.GetLength(), Digest: [sha256.Size]byte(file.GetSha256()),
	})
	if err != nil {
		return zero, nil, nil, err
	}
	digest, err := hex.DecodeString(candidate.SHA256)
	if err != nil {
		return zero, nil, nil, err
	}
	return header, &agentpb.WorkConfigurationReference{ConfigurationId: candidate.ID, EnvironmentId: plan.Environment,
		Generation: runtime.GetRenderGeneration(), Sha256: digest}, file, nil
}

func ManagedPostgresRestoreConfigurationStepID(workID string) (string, error) {
	anchor, err := ids.Timestamp(ids.KindWorkItem, workID)
	if err != nil {
		return "", err
	}
	return ids.DeriveAt(ids.KindStep, anchor, workID, "managed-postgres-restore/candidate-configuration"), nil
}
