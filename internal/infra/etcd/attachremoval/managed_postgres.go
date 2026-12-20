package attachremoval

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/internal/common/adapterprocedure"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func needsPostgresPrimary(input Input) bool {
	return NeedsAgent(input) && input.Backing.Desired.Adapter == "postgres"
}

func captureManagedPostgresPrimary(ctx context.Context, store DetachReader, input *Input) error {
	if !needsPostgresPrimary(*input) {
		return nil
	}
	owners, err := backingrecords.NewRepository(store)
	if err != nil {
		return err
	}
	target := input.Attach
	primary, revision, _, err := owners.ReadManagedPostgresCommandPrimary(ctx,
		target.BackingProjectID, target.BackingEnvironmentID, target.BackingServiceID, input.SnapshotRevision)
	if err != nil || primary == nil {
		return err
	}
	input.ManagedPrimary, err = (proto.MarshalOptions{Deterministic: true}).Marshal(primary)
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	input.ManagedPrimaryRevision = revision
	return nil
}

// ManagedCommandPrimary opens only the physical generation captured for this
// logical Backing Service. A Direct PostgreSQL source has no such generation.
func (input Input) ManagedCommandPrimary() (*agentpb.ManagedPostgresCommandPrimary, error) {
	if len(input.ManagedPrimary) == 0 && input.ManagedPrimaryRevision == 0 {
		return nil, nil
	}
	var primary agentpb.ManagedPostgresCommandPrimary
	if !needsPostgresPrimary(input) || input.ManagedPrimaryRevision <= 0 ||
		input.ManagedPrimaryRevision > input.SnapshotRevision || len(input.ManagedPrimary) == 0 ||
		len(input.ManagedPrimary) > 1024 || proto.Unmarshal(input.ManagedPrimary, &primary) != nil ||
		!adapterprocedure.ValidManagedPostgresPrimary(&primary, input.Attach.BackingServiceID) ||
		primary.ProjectId != input.Attach.BackingProjectID || primary.EnvironmentId != input.Attach.BackingEnvironmentID {
		return nil, errs.New(errs.KindValidationFailed, "Detach captured an invalid Managed PostgreSQL primary")
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&primary)
	if err != nil || !bytes.Equal(canonical, input.ManagedPrimary) {
		return nil, errs.New(errs.KindValidationFailed, "Detach Managed PostgreSQL primary capture is not canonical")
	}
	return &primary, nil
}

// ManagedPostgresPrimaryConditions guards the exact captured installation
// revision or the absence observed for a Direct credential command.
func ManagedPostgresPrimaryConditions(ctx context.Context, store Reader, input Input, revision int64,
) ([]keyvalue.Condition, error) {
	if !needsPostgresPrimary(input) {
		return nil, nil
	}
	key := backingrecords.ManagedPostgresInstallationKey(input.Attach.BackingProjectID)
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if read != nil {
		defer keyvalue.ClearValues(read.Values)
	}
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 ||
		read.Values[0] != nil && read.Values[0].Key != key {
		return nil, recordcodec.CorruptRecord()
	}
	if keyvalue.RevisionOf(read.Values[0]) != input.ManagedPrimaryRevision {
		return nil, errs.New(errs.KindStateConflict, "Detach backing PostgreSQL primary changed")
	}
	return []keyvalue.Condition{{Key: key, ModRevision: input.ManagedPrimaryRevision}}, nil
}
