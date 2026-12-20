package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationRuntimePin seals a precise running or prepared
// PostgreSQL container and its own managed data directory.
type PostgresReplicationRuntimePin struct {
	Target     FenceTarget             `json:"target"`
	Storage    PostgresStorageIdentity `json:"storage"`
	ConfigHash string                  `json:"config_hash"`
}

func (pin PostgresReplicationRuntimePin) Reference(inputID string) (RuntimeGeneration, error) {
	if pin.Target.Validate() != nil || pin.Target.Engine != Postgres || !pin.Storage.Valid() ||
		!validFenceDigest(pin.ConfigHash) {
		return RuntimeGeneration{}, invalidPostgresReplication()
	}
	pin.Target.StartedAt = pin.Target.StartedAt.UTC()
	canonical, err := json.Marshal(pin)
	if err != nil {
		return RuntimeGeneration{}, invalidPostgresReplication()
	}
	digest := sha256.Sum256(canonical)
	reference := workexecution.Input{ID: inputID, SHA256: hex.EncodeToString(digest[:])}
	if err := reference.Validate(); err != nil {
		return RuntimeGeneration{}, err
	}
	return RuntimeGeneration{Runtime: reference, VolumeID: pin.Target.DataVolumeID}, nil
}

type PostgresReplicationSlotIntent struct {
	AttemptID               string            `json:"attempt_id"`
	TaskID                  string            `json:"task_id"`
	WorkItemID              string            `json:"work_item_id"`
	Effect                  Effect            `json:"effect"`
	Source                  RuntimeGeneration `json:"source"`
	Slot                    string            `json:"slot"`
	MaximumRetainedWALBytes int64             `json:"maximum_retained_wal_bytes"`
}

type PostgresReplicationSlotPreflight struct {
	Intent       PostgresReplicationSlotIntent          `json:"intent"`
	Source       postgres16protocol.ReplicationIdentity `json:"source"`
	ObservedAt   time.Time                              `json:"observed_at"`
	WALKeepLimit int64                                  `json:"wal_keep_limit"`
	SlotAbsent   bool                                   `json:"slot_absent"`
}

type PostgresReplicationSlotGrant struct {
	Preflight  PostgresReplicationSlotPreflight `json:"preflight"`
	Revision   int64                            `json:"revision"`
	AdmittedAt time.Time                        `json:"admitted_at"`
	Replay     bool                             `json:"replay"`
}

// NewPostgresReplicationSlotIntent derives one source-local slot name from
// the reviewed allocation and the exact native Task and VerifyCandidate grant.
func NewPostgresReplicationSlotIntent(
	attempt workexecution.Attempt,
	effect Effect,
	source RuntimeGeneration,
	nonce [16]byte,
	maximumRetainedWALBytes int64,
) (PostgresReplicationSlotIntent, error) {
	if attempt.Validate() != nil || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		effect.Plan != attempt.Input || effect.Step != VerifyCandidate || effect.Sequence != 1 ||
		source.Runtime.Validate() != nil || nonce == ([16]byte{}) || maximumRetainedWALBytes <= 0 {
		return PostgresReplicationSlotIntent{}, invalidPostgresReplication()
	}
	digest := sha256.New()
	_, _ = digest.Write(
		[]byte(
			"postgres16-physical-slot-v1\x00" + attempt.TaskID + "\x00" + attempt.WorkItemID + "\x00" + attempt.Input.SHA256,
		),
	)
	_, _ = digest.Write(nonce[:])
	slot := "gp_r_" + hex.EncodeToString(digest.Sum(nil)[:24])
	return PostgresReplicationSlotIntent{
		AttemptID:               attempt.ID,
		TaskID:                  attempt.TaskID,
		WorkItemID:              attempt.WorkItemID,
		Effect:                  effect,
		Source:                  source,
		Slot:                    slot,
		MaximumRetainedWALBytes: maximumRetainedWALBytes,
	}, nil
}
