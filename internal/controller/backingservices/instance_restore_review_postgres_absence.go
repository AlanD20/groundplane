package backingservices

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

func sealDirectBackingAbsence(
	request InstanceRestoreRuntimeRequest,
	reply DirectBackingRestoreObservation,
	volumeRoot string,
	at time.Time,
	volume environmentprojection.EnvironmentVolumeIdentity,
	lineage backingchange.AbsentRuntimeLineage,
) (InstanceRestorePredecessor, error) {
	var zero InstanceRestorePredecessor
	observed, owner := reply.Absence, request.Owner
	retained := backingchange.RetainedPredecessorVolume{ID: volume.ID, Key: volume.Key}
	if observed == nil || reply.ContainerID != "" || reply.LocalImageID != "" || !reply.StartedAt.IsZero() ||
		reply.RestartPolicy != (backingchange.RestartPolicy{}) || !owner.OwnsRetainedVolume(volume.ID, volume.Key) ||
		observed.ConsumerNetworkID != owner.BackingNetworkID || observed.ConsumerDockerID == "" ||
		observed.RetainedVolume != retained || observed.PriorContainerID != lineage.ContainerID {
		return zero, invalidDirectBackingRestoreObservation()
	}
	proof := backingchange.DirectPredecessorAbsence{HostID: reply.HostID,
		ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID, ServiceID: owner.ServiceID,
		ConsumerNetworkID: observed.ConsumerNetworkID, ConsumerDockerID: observed.ConsumerDockerID,
		AuthorizedVolumeDirectory: owner.Environment.VolumeDir, RetainedVolume: &retained,
	}
	if lineage.ContainerID != "" {
		proof.PriorRuntime = &lineage
	}
	raw, ref, err := executionplan.CaptureBackingInstanceAbsence(
		ids.DeriveAt(ids.KindPlan, at, request.ReviewID, "instance-restore-absence"), volumeRoot, proof,
	)
	if err != nil {
		return zero, err
	}
	return InstanceRestorePredecessor{Absence: &ref, AbsenceBytes: raw, HostID: reply.HostID,
		Volume: retained.ID, Conditions: reply.Conditions}, nil
}
