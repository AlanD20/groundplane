package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func captureDirectPostgresPredecessor(
	ctx context.Context,
	request InstanceRestoreRuntimeRequest,
	revision int64,
	record backingpostgresruntime.Record,
	artifact *agentpb.ComposeArtifact,
	workload *agentpb.ComposeService,
	volume environmentprojection.EnvironmentVolumeIdentity,
	volumeRoot string,
	observe DirectBackingRestoreObserver,
) (InstanceRestorePredecessor, error) {
	host, plan, container, generation := directPostgresAppliedIdentity(record)
	return captureDirectBackingPredecessor(ctx, request, revision, backingchange.Postgres, directBackingGeneration{
		HostID: host, PlanID: plan, ContainerID: container, RenderGeneration: generation, ImageID: record.LocalImageID,
	}, artifact, workload, volume, volumeRoot, observe)
}

type directBackingGeneration struct {
	HostID, PlanID, ContainerID, ImageID string
	RenderGeneration                     uint64
}

func captureDirectBackingPredecessor(
	ctx context.Context,
	request InstanceRestoreRuntimeRequest,
	revision int64,
	engine backingchange.DatabaseEngine,
	identity directBackingGeneration,
	artifact *agentpb.ComposeArtifact,
	workload *agentpb.ComposeService,
	volume environmentprojection.EnvironmentVolumeIdentity,
	volumeRoot string,
	observe DirectBackingRestoreObserver,
) (InstanceRestorePredecessor, error) {
	var zero InstanceRestorePredecessor
	host, plan, container, generation := identity.HostID, identity.PlanID, identity.ContainerID, identity.RenderGeneration
	if ids.Validate(ids.KindHost, host) != nil || generation == 0 || volume.ID == request.CandidateVolumeID {
		return zero, invalidDirectBackingRestoreObservation()
	}
	// Release plans use the runtime artifact's actual plan label. The durable
	// acknowledgement refers to an enclosing operation input.
	if plan == "" {
		for _, label := range workload.GetExpectedLabels() {
			if label.GetKey() == "com.groundplane.plan-id" {
				plan = label.GetValue()
				break
			}
		}
	}
	if err := executionplan.ValidateCapturedArtifact(plan, generation, artifact); err != nil {
		return zero, err
	}
	proof, err := observe(ctx, DirectBackingRestoreObserveRequest{
		HostID: host, ServingRevision: revision, Applied: proto.CloneOf(artifact), ContainerID: container,
		ReadRevision: request.Owner.ReadRevision, LocalImageID: identity.ImageID, ConsumerNetworkID: request.Owner.BackingNetworkID,
		RetainedVolume: backingchange.RetainedPredecessorVolume{ID: volume.ID, Key: volume.Key},
	})
	if err != nil {
		return zero, err
	}
	if proof.HostID != host || proof.ArtifactID != artifact.GetArtifactId() || proof.ServingRevision != revision {
		return zero, invalidDirectBackingRestoreObservation()
	}
	at, err := ids.Timestamp(ids.KindPlan, request.ReviewID)
	if err != nil {
		return zero, err
	}
	owner := request.Owner
	if proof.Absence != nil {
		return sealDirectBackingAbsence(
			request,
			proof,
			volumeRoot,
			at,
			volume,
			backingchange.AbsentRuntimeLineage{
				ContainerID:      container,
				AppliedPlanID:    plan,
				RenderGeneration: generation,
			},
		)
	}
	if proof.LocalImageID != identity.ImageID || proof.StartedAt.IsZero() || proof.StartedAt.Location() != time.UTC ||
		container != "" && proof.ContainerID != container {
		return zero, invalidDirectBackingRestoreObservation()
	}
	encoded, reference, err := executionplan.CaptureBackingInstancePredecessor(
		ids.DeriveAt(ids.KindPlan, at, request.ReviewID, "instance-restore-prior"),
		volumeRoot, executionplan.BackingInstancePredecessorCapture{
			HostID: host, ServingRevision: revision, ConsumerNetworkID: owner.BackingNetworkID, Applied: artifact,
			Target: backingchange.FenceTarget{
				Engine: engine, ContainerID: proof.ContainerID, ImageID: proof.LocalImageID,
				StartedAt: proof.StartedAt, ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID,
				ServiceID: owner.ServiceID, ComposeName: workload.GetComposeName(), AppliedPlanID: plan,
				RenderGeneration: generation, DataVolumeID: volume.ID, DataVolumeKey: volume.Key,
				RestartPolicy: proof.RestartPolicy,
			},
		})
	if err != nil {
		return zero, err
	}
	return InstanceRestorePredecessor{Runtime: &reference, RuntimeBytes: encoded, HostID: host, Volume: volume.ID,
		Conditions: proof.Conditions}, nil
}

func directPostgresAppliedIdentity(
	record backingpostgresruntime.Record,
) (host, plan, container string, generation uint64) {
	if restoral := record.Restoral; restoral != nil {
		return restoral.Predecessor.HostID, restoral.Predecessor.Target.AppliedPlanID,
			restoral.Original.ContainerID, restoral.Predecessor.Target.RenderGeneration
	}
	if receipt := record.Provisioning; receipt != nil {
		return receipt.Attempt.Executor.HostID, receipt.Attempt.Input.ID, receipt.Observation.ContainerID, receipt.RenderGeneration
	}
	if receipt := record.Restore; receipt != nil {
		return receipt.Attempt.Executor.HostID, receipt.Restore.Plan.ID,
			receipt.Restore.Witness.Observation.Candidate.Prepared.ContainerID, receipt.RenderGeneration
	}
	if receipt := record.Rollback; receipt != nil {
		original := receipt.Rollback.Original.Target
		return receipt.Attempt.Executor.HostID, original.AppliedPlanID, receipt.Rollback.Witness.Request.Original.ContainerID, original.RenderGeneration
	}
	if receipt := record.RuntimeChange; receipt != nil {
		runtimeChange := receipt.RuntimeChange
		return receipt.Attempt.Executor.HostID, runtimeChange.Plan.ID,
			runtimeChange.Restarted.Serving.Candidate.Prepared.ContainerID, receipt.RenderGeneration
	}
	if ack := record.Deployment; ack != nil {
		return ack.Executor.HostID, "", "", ack.RenderGeneration
	}
	return "", "", "", 0
}
