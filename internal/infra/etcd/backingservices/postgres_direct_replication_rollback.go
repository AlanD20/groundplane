package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// ReadDirectPostgresReplicationRollbackPredecessor reopens the pre-change
// endpoint witness bound by the committed writer fence. Its live serving
// comparisons were consumed by the forward publication.
func ReadDirectPostgresReplicationRollbackPredecessor(ctx context.Context, store interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}, source PostgresReplicationWriterFenceSource, intent backingchange.PostgresReplicationWriterFenceIntent,
) (backingchange.DirectPredecessor, []keyvalue.Condition, error) {
	var zero backingchange.DirectPredecessor
	if intent.Original != source.Original || intent.Binding.Mode != backingchange.Direct ||
		intent.Effect.Plan != source.WorkInput || intent.FenceRevision <= 0 {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	key, memberKey := DirectPostgresReplicationEndpointKey(
		source.WorkID,
	), workqueue.TaskItemKey(
		source.TaskID,
		source.WorkID,
	)
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Revision: source.Revision, Keys: []string{key, memberKey}})
	if err != nil {
		return zero, nil, err
	}
	if read == nil || read.ReadRevision != source.Revision || len(read.Values) != 2 {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	defer keyvalue.ClearValues(read.Values)
	row, member := read.Values[0], read.Values[1]
	if row == nil || member == nil || row.Key != key || member.Key != memberKey || row.Version != 1 ||
		member.Version != 1 ||
		row.ModRevision <= 0 ||
		row.ModRevision >= intent.FenceRevision ||
		row.ModRevision != member.ModRevision {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	owner, err := recordcodec.Decode[workqueue.ClaimOwner](member.Value, "execution_owner")
	if err != nil || owner != (workqueue.ClaimOwner{TaskID: source.TaskID, WorkItemID: source.WorkID}) {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	witness, err := recordcodec.Decode[directPostgresReplicationEndpointWitness](
		row.Value,
		directPostgresReplicationEndpointKind,
	)
	if err != nil || witness.validate(source) != nil || witness.ReadRevision >= row.ModRevision {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	original, proof := witness.Target.Predecessor, witness.Observed
	digest := sha256.Sum256(append([]byte("groundplane/postgres-direct-replication-endpoint/v1\x00"), row.Value...))
	authority := workexecution.Input{ID: witness.Target.PriorReference.ID, SHA256: hex.EncodeToString(digest[:])}
	binding, err := postgresReplicationWriterFenceBinding(backingchange.Direct, original.ConsumerNetworkID,
		proof.ConsumerDockerID, proof.ConsumerEndpointID, proof.ConsumerIP, authority)
	if err != nil || binding != intent.Binding || !slices.Contains(witness.Conditions, keyvalue.Condition{
		Key: backingpostgresruntime.Key(source.EnvironmentID, source.ServiceID), ModRevision: original.ServingRevision,
	}) {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	return original, []keyvalue.Condition{
		{Key: key, ModRevision: row.ModRevision},
		{Key: memberKey, ModRevision: member.ModRevision},
	}, nil
}
