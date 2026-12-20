package serviceobserver

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type postgresAbsenceCensus func(context.Context, backingfence.AbsenceTarget) (backingfence.AbsenceReceipt, error)

// NewWithPostgresAbsence adds Backing storage observation using the Agent's
// configured volume root. Observation inputs never supply a host path.
func NewWithPostgresAbsence(engine Engine, volumeRoot string) (*Observer, error) {
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return nil, err
	}
	observer, err := NewWithEngine(engine)
	if err != nil {
		return nil, err
	}
	observer.provePostgresAbsence = func(ctx context.Context, input backingfence.AbsenceTarget) (backingfence.AbsenceReceipt, error) {
		return backingfence.ObserveDirectRestoreAbsence(ctx, volumeRoot, input)
	}
	if volumes, ok := engine.(postgresReplicationVolumeReader); ok {
		observer.postgresSource = &postgresReplicationSourceReader{
			volumes: volumes, volumeRoot: volumeRoot, readStorage: composehelper.InspectPostgresRetainedData,
		}
	}
	return observer, nil
}

func (observer *Observer) observePostgresAbsence(ctx context.Context, target *agentpb.ServiceObservationTarget,
	row *agentpb.ServiceObservationRow,
) {
	probe := serviceobservation.BackingGenerationProbe(target)
	scope := probe.AbsenceScope
	proof, err := observer.provePostgresAbsence(ctx, backingfence.AbsenceTarget{
		ProjectID: probe.ProjectId, EnvironmentID: target.EnvironmentId, ServiceID: target.ServiceId,
		PriorContainerID: probe.ContainerId, ConsumerNetwork: backingfence.AbsenceNetwork{ID: scope.ConsumerNetworkId},
		RetainedVolumes: []backingfence.AbsenceVolume{{ID: scope.RetainedVolumeId, Key: scope.RetainedVolumeKey}},
	})
	if err != nil || ctx.Err() != nil || proof.ProjectID != probe.ProjectId ||
		proof.EnvironmentID != target.EnvironmentId ||
		proof.ServiceID != target.ServiceId ||
		proof.ConsumerNetworkID != scope.ConsumerNetworkId ||
		proof.PriorContainerID != probe.ContainerId ||
		proof.IsolatedCandidateID != "" ||
		proof.DormantCandidateID != "" ||
		proof.PrivateDockerID != "" ||
		proof.InactiveProxyID != "" {
		return
	}
	observed := &agentpb.PostgresAbsenceObservation{ArtifactId: probe.ArtifactId, Scope: proto.CloneOf(scope),
		ConsumerDockerId: proof.ConsumerDockerID, PriorContainerId: proof.PriorContainerID}
	if !serviceobservation.PostgresAbsenceMatches(probe, observed) {
		return
	}
	row.Outcome = &agentpb.ServiceObservationRow_Replicas{Replicas: &agentpb.ServiceReplicaCounts{}}
	if target.GetMysqlGenerationProbe() != nil {
		row.MysqlAbsence = observed
	} else {
		row.PostgresAbsence = observed
	}
}
