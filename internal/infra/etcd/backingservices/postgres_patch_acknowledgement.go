package backingservices

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

// An ordinary Service Deploy acknowledges the patch alongside the generic
// serving Release, independently of the Environment Compose projection.
func (repository *Repository) readOrdinaryPostgresPatchAcknowledgement(ctx context.Context, owner BackupOwner,
	record backingpostgresruntime.Record, runtimeRevision int64,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	key := serviceruntimerecord.Key(owner.ServiceID)
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Revision: owner.ReadRevision, Keys: []string{key}},
	)
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != 1 {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil || row.Key != key || row.ModRevision <= 0 || row.ModRevision != runtimeRevision ||
		row.ModRevision > owner.ReadRevision || record.Deployment == nil {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	ack, err := releases.DecodeReleaseRecord[serviceruntimerecord.Record](row.Value, "service-acknowledged-runtime")
	defer clear(ack.Runtime.CurrentArtifact)
	defer clear(ack.Runtime.RetainedPriorArtifact)
	if err != nil || serviceruntimerecord.Validate(ack) != nil || ack.EnvironmentID != owner.EnvironmentID ||
		ack.Runtime.ServiceID != owner.ServiceID || ack.Runtime.ReleaseID != record.DeploymentReleaseID ||
		ack.Source != *record.Deployment || !bytes.Equal(ack.Runtime.CurrentArtifact, record.Artifact) {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	return keyvalue.Condition{Key: key, ModRevision: runtimeRevision}, nil
}
