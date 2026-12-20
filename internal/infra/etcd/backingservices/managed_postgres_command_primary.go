package backingservices

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ReadManagedPostgresCommandPrimary binds a credential command to the
// acknowledged physical primary at the same revision as its Backing Service.
// The returned conditions belong to the capture publication transaction.
func (repository *Repository) ReadManagedPostgresCommandPrimary(
	ctx context.Context,
	projectID, environmentID, serviceID string,
	revision int64,
) (*agentpb.ManagedPostgresCommandPrimary, int64, []keyvalue.Condition, error) {
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || revision <= 0 ||
		ids.Validate(ids.KindProject, projectID) != nil || ids.Validate(ids.KindEnvironment, environmentID) != nil ||
		ids.Validate(ids.KindService, serviceID) != nil {
		return nil, 0, nil, invalidManagedPostgresInstallation()
	}
	key := ManagedPostgresInstallationKey(projectID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Revision: revision, Keys: []string{key}})
	if err != nil {
		return nil, 0, nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return nil, 0, nil, invalidManagedPostgresInstallation()
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil {
		return nil, 0, []keyvalue.Condition{{Key: key}}, nil
	}
	owner, err := repository.ReadBackupOwner(ctx, projectID, revision)
	if err != nil {
		return nil, 0, nil, err
	}
	if owner.EnvironmentID != environmentID || owner.ServiceID != serviceID {
		return nil, 0, nil, invalidManagedPostgresInstallation()
	}
	installed, err := repository.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return nil, 0, nil, err
	}
	return installed.CommandPrimary(), installed.Revision, slices.Clone(installed.Conditions), nil
}

func (snapshot ManagedPostgresInstallationSnapshot) CommandPrimary() *agentpb.ManagedPostgresCommandPrimary {
	topology := snapshot.Installation.Topology
	primary := topology.Primary
	return &agentpb.ManagedPostgresCommandPrimary{HostId: topology.HostID, ContainerId: primary.ContainerID,
		ServiceId: primary.ServiceID, ProjectId: primary.ProjectID, EnvironmentId: primary.EnvironmentID, ImageId: primary.ImageID,
		PlanId: primary.AppliedPlanID, RenderGeneration: primary.RenderGeneration, StartedAt: timestamppb.New(primary.StartedAt)}
}
