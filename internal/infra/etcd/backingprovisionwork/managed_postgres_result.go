package backingprovisionwork

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

const managedPostgresCompletionKind = "backing-provision-managed-postgres-completion"

type ManagedPostgresCompletionRecord struct {
	Attempt        workexecution.Attempt                 `json:"attempt"`
	Checkpoint     workexecution.Checkpoint              `json:"checkpoint"`
	Topology       backingchange.ManagedPostgresTopology `json:"topology"`
	ReadbackSHA256 string                                `json:"readback_sha256"`
}

func (receipt ManagedPostgresCompletionRecord) MatchesReadback(raw []byte) bool {
	digest := sha256.Sum256(raw)
	return receipt.ReadbackSHA256 == hex.EncodeToString(digest[:])
}

func prepareManagedPostgresResult(attempt workexecution.Attempt, checkpoint workexecution.Checkpoint,
	topology backingchange.ManagedPostgresTopology, readback []byte,
) (keyvalue.Mutation, error) {
	digest := sha256.Sum256(readback)
	receipt := ManagedPostgresCompletionRecord{Attempt: attempt, Checkpoint: checkpoint, Topology: topology,
		ReadbackSHA256: hex.EncodeToString(digest[:])}
	if err := receipt.validate(attempt, checkpoint); err != nil {
		return keyvalue.Mutation{}, err
	}
	raw, err := recordcodec.Encode(managedPostgresCompletionKind, receipt)
	if err != nil {
		return keyvalue.Mutation{}, err
	}
	return keyvalue.Mutation{Type: keyvalue.MutationPut, Key: ResultKey(attempt.ID), Value: raw}, nil
}

// ReadManagedPostgresCompleted authenticates the original installation result
// independently of the current primary, which a later action may have replaced.
func (repository *Repository) ReadManagedPostgresCompleted(ctx context.Context, attempt workexecution.Attempt,
	checkpoint workexecution.Checkpoint, revision int64,
) (ManagedPostgresCompletionRecord, keyvalue.Condition, error) {
	var zero ManagedPostgresCompletionRecord
	if attempt.Validate() != nil || revision <= 0 {
		return zero, keyvalue.Condition{}, invalid("Managed PostgreSQL completion requires an exact retained attempt")
	}
	key := ResultKey(attempt.ID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return zero, keyvalue.Condition{}, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return zero, keyvalue.Condition{}, invalid("Managed PostgreSQL completion receipt could not be read")
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision <= 0 || row.ModRevision > revision {
		return zero, keyvalue.Condition{}, invalid("Managed PostgreSQL completion receipt ownership is invalid")
	}
	receipt, err := recordcodec.Decode[ManagedPostgresCompletionRecord](row.Value, managedPostgresCompletionKind)
	if err != nil {
		return zero, keyvalue.Condition{}, err
	}
	if err := receipt.validate(attempt, checkpoint); err != nil {
		return zero, keyvalue.Condition{}, err
	}
	return receipt, keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, nil
}

func (receipt ManagedPostgresCompletionRecord) validate(
	attempt workexecution.Attempt,
	checkpoint workexecution.Checkpoint,
) error {
	saved := receipt.Attempt
	digest, digestErr := hex.DecodeString(receipt.ReadbackSHA256)
	evidence, proofErr := receipt.Topology.Reference(attempt.Input.ID)
	if attempt.Validate() != nil || saved.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Outcome != workexecution.Succeeded || saved.Outcome != attempt.Outcome || !workexecution.SameAssignment(saved, attempt) ||
		attempt.StartedAt == nil || saved.StartedAt == nil || !saved.StartedAt.Equal(*attempt.StartedAt) ||
		attempt.FinishedAt == nil || saved.FinishedAt == nil || !saved.FinishedAt.Equal(*attempt.FinishedAt) ||
		attempt.Result == nil || saved.Result == nil || *saved.Result != *attempt.Result || evidence != *attempt.Result || proofErr != nil ||
		digestErr != nil || len(digest) != sha256.Size || receipt.ReadbackSHA256 != hex.EncodeToString(digest) ||
		receipt.Checkpoint != checkpoint || checkpoint.AttemptID != attempt.ID || checkpoint.Evidence.ID != attempt.Input.ID ||
		receipt.Topology.ObservedAt.Before(
			checkpoint.RecordedAt,
		) || receipt.Topology.ObservedAt.After(*attempt.FinishedAt) {
		return invalid("Managed PostgreSQL completion receipt differs from the accepted attempt and topology")
	}
	return nil
}
