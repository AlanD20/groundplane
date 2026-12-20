package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	backingChangePostgresFenceAction = "backing_change_postgres_fence_action"
	backingChangePostgresFenceReport = "backing_change_postgres_fence_report"
)

// AdmitBackingChangePostgresFenceAction requests durable admission of one
// exact original-container mutation. A replay acknowledgement is evidence
// that the action was already admitted and cannot authorize another dispatch.
func (exchange *nativeExchange) AdmitBackingChangePostgresFenceAction(ctx context.Context,
	mutation backupruntime.PostgresInstanceFenceMutation,
) (replay bool, err error) {
	identity, err := postgresFenceAttempt(ctx, mutation.Binding)
	if err != nil {
		return false, err
	}
	target := mutation.Target
	if target.Validate() != nil || target.Engine != backingchange.Postgres || target.StartedAt.UnixNano() <= 0 ||
		!mutation.Storage.Valid() ||
		target.DataVolumeID != mutation.Binding.Effect.Target.VolumeID ||
		mutation.Binding.Effect.Target.Runtime.Validate() != nil {
		return false, invalidNativePostgresFence()
	}
	request := &agentpb.BackingChangePostgresFenceActionRequest{
		Attempt: identity, GrantRevision: mutation.Binding.GrantRevision,
		ContainerId: target.ContainerID, StartedAtUnixNano: target.StartedAt.UnixNano(),
		DataDevice: mutation.Storage.Device, DataInode: mutation.Storage.Inode,
	}
	switch mutation.Action {
	case backingfence.DisableRestart:
		request.Action = agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_DISABLE_RESTART
	case backingfence.RequestShutdown:
		request.Action = agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN
		request.RestartDisabled = true
	default:
		return false, invalidNativePostgresFence()
	}
	kind, key, err := backingChangeProofResponseKey(
		false,
		request.GetGrantRevision(),
		request,
		"",
		backingChangePostgresFenceAction,
	)
	if err != nil {
		return false, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresFenceActionRequest{
			BackingChangePostgresFenceActionRequest: request,
		}},
		identity,
		kind,
		key,
	)
	if err != nil {
		return false, err
	}
	return response.GetBackingChangePostgresFenceActionAck().GetReplay(), nil
}

// ReportBackingChangePostgresFence returns the Controller's committed proof
// and receipt revision for the exact clean exit or missing-primary census.
func (exchange *nativeExchange) ReportBackingChangePostgresFence(ctx context.Context,
	observation backupruntime.PostgresInstanceFenceObservation,
) (workexecution.Input, int64, error) {
	report, err := encodeNativePostgresFenceReport(ctx, observation)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	kind, key, err := backingChangeProofResponseKey(
		false,
		report.GetGrantRevision(),
		report,
		"",
		backingChangePostgresFenceReport,
	)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresFenceReport{
			BackingChangePostgresFenceReport: report,
		}},
		report.GetAttempt(),
		kind,
		key,
	)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	ack := response.GetBackingChangePostgresFenceReceiptAck()
	proof := workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}
	return proof, ack.GetReceiptRevision(), nil
}

func postgresFenceAttempt(
	ctx context.Context,
	binding backupruntime.PostgresInstanceFenceBinding,
) (*agentpb.WorkAttemptIdentity, error) {
	attempt, effect := binding.Attempt, binding.Effect
	if ctx == nil || attempt.Direction != workexecution.Forward || attempt.StartedAt == nil ||
		binding.GrantRevision <= 0 || effect.Step != backingchange.FenceOriginal || effect.Plan != attempt.Input ||
		binding.Candidate.Effect.Step != backingchange.VerifyCandidate || binding.Candidate.Effect.Plan != attempt.Input ||
		binding.Candidate.Effect.Sequence != 1 || effect.Sequence != 2 ||
		effect.After != binding.Candidate.Proof || effect.After.Validate() != nil {
		return nil, invalidNativePostgresFence()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return workexecution.EncodeAgentAttempt(attempt)
}

func encodeNativePostgresFenceReport(ctx context.Context, observation backupruntime.PostgresInstanceFenceObservation) (
	*agentpb.BackingChangePostgresFenceReport, error,
) {
	identity, err := postgresFenceAttempt(ctx, observation.Binding)
	if err != nil {
		return nil, err
	}
	attempt := observation.Binding.Attempt
	if observation.ObservedAt.Before(*attempt.StartedAt) || !observation.ObservedAt.Before(attempt.Deadline) ||
		(observation.Original == nil) == (observation.Absence == nil) {
		return nil, invalidNativePostgresFence()
	}
	report := &agentpb.BackingChangePostgresFenceReport{
		Attempt: identity, GrantRevision: observation.Binding.GrantRevision, ObservedAtUnixNano: observation.ObservedAt.UnixNano(),
	}
	if original := observation.Original; original != nil {
		if observation.Binding.Effect.Target.Runtime.Validate() != nil || original.Status != backingfence.Exited ||
			!original.Fenced() || original.ExitCode != 0 || original.StartedAt.UnixNano() <= 0 || original.FinishedAt.After(observation.ObservedAt) ||
			!observation.Storage.Valid() {
			return nil, invalidNativePostgresFence()
		}
		report.Result = &agentpb.BackingChangePostgresFenceReport_Original{
			Original: &agentpb.BackingChangePostgresFencedRuntime{
				ContainerId: original.ContainerID, StartedAtUnixNano: original.StartedAt.UnixNano(),
				FinishedAtUnixNano: original.FinishedAt.UnixNano(), RestartDisabled: original.RestartDisabled, ExitCode: proto.Int32(0),
				DataDevice: observation.Storage.Device, DataInode: observation.Storage.Inode,
			},
		}
		return report, nil
	}
	absence := observation.Absence
	managed := absence.PrivateDockerID != "" || absence.InactiveProxyID != "" || absence.InactiveProxyEpoch != 0
	target := observation.Binding.Effect.Target
	if target.Runtime != (workexecution.Input{}) ||
		target.VolumeID != "" && ids.Validate(ids.KindVolume, target.VolumeID) != nil ||
		managed && target.VolumeID == "" ||
		observation.Storage != (backingchange.PostgresStorageIdentity{}) ||
		absence.IsolatedCandidateID != "" ||
		managed &&
			(absence.PrivateDockerID == "" || absence.InactiveProxyID == "" || absence.InactiveProxyEpoch == 0) {
		return nil, invalidNativePostgresFence()
	}
	report.Result = &agentpb.BackingChangePostgresFenceReport_Absence{
		Absence: &agentpb.BackingChangePostgresAbsentRuntime{
			ProjectId: absence.ProjectID, EnvironmentId: absence.EnvironmentID, ServiceId: absence.ServiceID,
			ConsumerNetworkId: absence.ConsumerNetworkID, ConsumerDockerId: absence.ConsumerDockerID, PriorContainerId: absence.PriorContainerID,
			CheckedConsumerIds: append(
				[]string(nil),
				absence.CheckedConsumerIDs...), ObservedVolumeIds: append([]string(nil), absence.ObservedVolumeIDs...),
			DormantCandidateId: absence.DormantCandidateID,
			PrivateDockerId:    absence.PrivateDockerID, InactiveProxyId: absence.InactiveProxyID, InactiveProxyEpoch: absence.InactiveProxyEpoch,
		},
	}
	return report, nil
}

func postgresFenceActionAckRoute(ack *agentpb.BackingChangePostgresFenceActionAck) (kind, key string, err error) {
	request := ack.GetAdmitted()
	if request == nil || ack.GetActionRevision() <= request.GetGrantRevision() {
		return "", "", invalidNativePostgresFence()
	}
	return backingChangeProofResponseKey(
		false,
		request.GetGrantRevision(),
		request,
		"",
		backingChangePostgresFenceAction,
	)
}

func postgresFenceReceiptAckRoute(ack *agentpb.BackingChangePostgresFenceReceiptAck) (kind, key string, err error) {
	report := ack.GetAccepted()
	proof := workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}
	if report == nil || ack.GetReceiptRevision() <= report.GetGrantRevision() || proof.Validate() != nil {
		return "", "", invalidNativePostgresFence()
	}
	return backingChangeProofResponseKey(false, report.GetGrantRevision(), report, "", backingChangePostgresFenceReport)
}

func invalidNativePostgresFence() error {
	return errs.New(errs.KindStateConflict, "postgres fence evidence differs from its pending grant")
}
