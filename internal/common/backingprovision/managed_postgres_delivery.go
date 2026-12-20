package backingprovision

import (
	"bytes"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// EncodeManagedPostgresAssignment encodes the one typed Managed plan and its
// protected source reference. The bootstrap file contents travel separately.
func EncodeManagedPostgresAssignment(attempt workexecution.Attempt, wire []byte,
	configuration *agentpb.WorkConfigurationReference, ownerHeadRevision int64,
) (*agentpb.BackingProvisionAssignment, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	message := &agentpb.BackingProvisionAssignment{
		Attempt: identity,
		ManagedPostgres: &agentpb.ManagedPostgresProvisionAssignment{
			Plan: bytes.Clone(wire), Configuration: proto.CloneOf(configuration), OwnerHeadRevision: ownerHeadRevision,
		},
	}
	if _, _, err := DecodeManagedPostgresAssignment(message, attempt.Executor); err != nil {
		return nil, err
	}
	return message, nil
}

func ManagedPostgresBootstrapFile(
	attempt workexecution.Attempt,
	plan ManagedPostgresProvision,
) (entrymaterialization.Header, *agentpb.MaterializeFile, error) {
	var file agentpb.MaterializeFile
	if attempt.StartedAt == nil || attempt.Direction != workexecution.Forward || attempt.TaskID != plan.TaskID ||
		attempt.WorkItemID != plan.WorkItemID || attempt.Input.ID != plan.PlanID ||
		proto.Unmarshal(plan.Environment, &file) != nil || len(file.GetSha256()) != sha256.Size ||
		file.GetServiceId() != plan.PrimaryID || file.GetEnvironmentId() != plan.EnvironmentID ||
		file.GetOutputKind() != agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV {
		return entrymaterialization.Header{}, nil, invalidManagedPostgresProvision()
	}
	stage, err := ManagedPostgresStageID(attempt.WorkItemID, ManagedWriteConfiguration)
	if err != nil {
		return entrymaterialization.Header{}, nil, err
	}
	var digest entrymaterialization.Digest
	copy(digest[:], file.Sha256)
	header, err := entrymaterialization.NewHeader(entrymaterialization.HeaderSpec{
		TaskID: plan.TaskID, StepID: stage, EnvironmentID: plan.EnvironmentID, Generation: 1,
		Destination: file.Destination, ServiceID: file.ServiceId, ServiceName: file.ServiceName, OutputKind: entrymaterialization.OutputGeneratedEnv,
		UID: file.Uid, GID: file.Gid, Mode: entrymaterialization.Mode(file.Mode), Length: file.Length, Digest: digest,
	})
	return header, &file, err
}

func DecodeManagedPostgresAssignment(message *agentpb.BackingProvisionAssignment, identity workexecution.Identity) (
	workexecution.Attempt, ManagedPostgresProvision, error,
) {
	var noAttempt workexecution.Attempt
	var zero ManagedPostgresProvision
	if message == nil || message.ManagedPostgres == nil || message.Input != nil || len(message.RecoverySource) != 0 ||
		message.ManagedPostgres.OwnerHeadRevision <= 0 || proto.Size(message) > MaximumInputBytes+4096 ||
		executionplan.RejectUnknown(message) != nil {
		return noAttempt, zero, invalidManagedPostgresProvision()
	}
	attempt, err := workexecution.DecodeAgentAttempt(message.Attempt, identity)
	if err != nil {
		return noAttempt, zero, err
	}
	plan, reference, err := DecodeManagedPostgresProvision(message.ManagedPostgres.Plan)
	if err != nil || identity.Executor != workexecution.Agent || attempt.Direction != workexecution.Forward ||
		attempt.Input != reference ||
		plan.TaskID != attempt.TaskID ||
		plan.WorkItemID != attempt.WorkItemID ||
		plan.Placement.HostID != identity.HostID {
		return noAttempt, zero, invalidManagedPostgresProvision()
	}
	configuration := message.ManagedPostgres.Configuration
	id, err := ManagedPostgresBootstrapConfigurationID(plan.PlanID)
	var zeroDigest [sha256.Size]byte
	if err != nil || configuration.GetConfigurationId() != id ||
		configuration.GetEnvironmentId() != plan.EnvironmentID ||
		configuration.GetGeneration() != 1 ||
		len(configuration.GetSha256()) != sha256.Size ||
		bytes.Equal(configuration.GetSha256(), zeroDigest[:]) {
		return noAttempt, zero, invalidManagedPostgresProvision()
	}
	return attempt, plan, nil
}

// EncodeManagedPostgresRecoveryAssignment delivers only the sealed installation
// plan and failed boundary. Cleanup has no bootstrap source or desired head.
func EncodeManagedPostgresRecoveryAssignment(
	attempt workexecution.Attempt,
	wire []byte,
	recovery ManagedPostgresRecovery,
) (
	*agentpb.BackingProvisionAssignment, error,
) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	plan, _, err := DecodeManagedPostgresProvision(wire)
	if err != nil {
		return nil, err
	}
	if err := recovery.ValidateFor(attempt, plan); err != nil {
		return nil, err
	}
	source, err := EncodeManagedPostgresRecovery(recovery, plan)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingProvisionAssignment{Attempt: identity, RecoverySource: source,
		ManagedPostgres: &agentpb.ManagedPostgresProvisionAssignment{Plan: bytes.Clone(wire)}}, nil
}

func DecodeManagedPostgresRecoveryAssignment(
	message *agentpb.BackingProvisionAssignment,
	identity workexecution.Identity,
) (
	workexecution.Attempt, ManagedPostgresProvision, ManagedPostgresRecovery, error,
) {
	var noAttempt workexecution.Attempt
	var noPlan ManagedPostgresProvision
	var noRecovery ManagedPostgresRecovery
	managed := message.GetManagedPostgres()
	if managed == nil || message.Input != nil || managed.Configuration != nil || managed.OwnerHeadRevision != 0 ||
		proto.Size(
			message,
		) > MaximumInputBytes+2*MaximumProgressBytes+4096 || executionplan.RejectUnknown(message) != nil {
		return noAttempt, noPlan, noRecovery, invalidManagedPostgresProvision()
	}
	attempt, err := workexecution.DecodeAgentAttempt(message.Attempt, identity)
	if err != nil {
		return noAttempt, noPlan, noRecovery, err
	}
	plan, _, err := DecodeManagedPostgresProvision(managed.Plan)
	if err != nil {
		return noAttempt, noPlan, noRecovery, err
	}
	recovery, err := DecodeManagedPostgresRecovery(message.RecoverySource, plan)
	if err != nil {
		return noAttempt, noPlan, noRecovery, err
	}
	if err := recovery.ValidateFor(attempt, plan); err != nil {
		return noAttempt, noPlan, noRecovery, err
	}
	return attempt, plan, recovery, nil
}
