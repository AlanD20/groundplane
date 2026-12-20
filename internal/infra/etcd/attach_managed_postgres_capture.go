package etcd

import (
	"context"

	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintattachinputs"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"google.golang.org/protobuf/proto"
)

func captureManagedPostgresAttachPrimary(
	ctx context.Context,
	store hierarchyStore,
	generation *blueprintattachinputs.Generation,
	revision int64,
	hostID string,
) ([]keyvalue.Condition, error) {
	provision := generation.Provision
	if generation.AdapterKey != "postgres" || provision == nil || !provision.RequiresProvisioning {
		return nil, nil
	}
	owners, err := backingrecords.NewRepository(store)
	if err != nil {
		return nil, err
	}
	primary, installedRevision, conditions, err := owners.ReadManagedPostgresCommandPrimary(ctx,
		generation.BackingProjectID, generation.BackingEnvironmentID, generation.BackingServiceID, revision)
	if err != nil || primary == nil {
		return conditions, err
	}
	if hostID != "" && primary.HostId != hostID {
		return nil, errs.New(errs.KindStateConflict, "Managed PostgreSQL primary belongs to a different Attach host")
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(primary)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	capture := *provision
	capture.ManagedPrimary, capture.ManagedPrimaryRevision = raw, installedRevision
	generation.Provision = &capture
	return conditions, nil
}
