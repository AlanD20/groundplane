package backingchange

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const maximumPostgresReplicationProofBytes = 8 * 1024

// PostgresReplicationSource is collected after the source write fence has
// drained and excluded writers while preserving its private replication path.
// The fixed primary probe must flush all previously acknowledged commits,
// including asynchronous commits, before capturing the IDENTIFY_SYSTEM pair.
type PostgresReplicationSource struct {
	Runtime       RuntimeGeneration                      `json:"runtime"`
	Identity      postgres16protocol.ReplicationIdentity `json:"identity"`
	ServerVersion string                                 `json:"server_version"`
	InRecovery    bool                                   `json:"in_recovery"`
}

type postgresReplicationCutoff struct {
	Effect     Effect                    `json:"effect"`
	WriteFence workexecution.Input       `json:"write_fence"`
	Source     PostgresReplicationSource `json:"source"`
}

// PostgresReplicationCandidate is collected from the exact selected candidate.
// StreamingFrom must identify the independently attested replication sender,
// not the candidate's configured hostname or a reused slot name.
type PostgresReplicationCandidate struct {
	Runtime       RuntimeGeneration                 `json:"runtime"`
	StreamingFrom RuntimeGeneration                 `json:"streaming_from"`
	Replay        postgres16protocol.PhysicalReplay `json:"replay"`
}

type postgresReplicationProof struct {
	Effect    Effect                       `json:"effect"`
	Cutoff    postgresReplicationCutoff    `json:"cutoff"`
	Candidate PostgresReplicationCandidate `json:"candidate"`
}

// CapturePostgresReplicationCutoff produces the final commit reference for the
// pending FenceOriginal receipt. The write fence must have separate durable
// evidence, and that same reference must become the receipt's Proof.
func CapturePostgresReplicationCutoff(plan Plan, cutover Cutover, inputID string, writerFence workexecution.Input,
	source PostgresReplicationSource,
) ([]byte, workexecution.Input, error) {
	if plan.Operation != ChangeRuntime || cutover.Validate(plan) != nil || cutover.Pending == nil ||
		cutover.Pending.Step != FenceOriginal ||
		writerFence.Validate() != nil {
		return nil, workexecution.Input{}, invalidPostgresReplication()
	}
	cutoff := postgresReplicationCutoff{Effect: *cutover.Pending, WriteFence: writerFence, Source: source}
	if err := validatePostgresReplicationCutoff(cutoff, plan, *cutover.Pending, writerFence); err != nil {
		return nil, workexecution.Input{}, err
	}
	return encodePostgresReplicationProof(inputID, cutoff)
}

// OpenPostgresReplicationCutoff validates the exact persisted disconnect proof
// and WAL boundary for the original runtime. The published cutoff must retain
// the source lineage that was observed while seeding the standby.
func OpenPostgresReplicationCutoff(plan Plan, effect Effect, writerFence, reference workexecution.Input, encoded []byte,
	sourceFloor postgres16protocol.ReplicationIdentity,
) (PostgresReplicationSource, error) {
	cutoff, err := decodePostgresReplicationCutoff(plan, effect, writerFence, reference, encoded)
	if err != nil {
		return PostgresReplicationSource{}, err
	}
	source := cutoff.Source.Identity
	position, _ := postgres16protocol.ParseWALLSN(source.FlushLSN)
	floor, floorErr := postgres16protocol.ParseWALLSN(sourceFloor.FlushLSN)
	if sourceFloor.Validate() != nil || floorErr != nil || source.SystemID != sourceFloor.SystemID ||
		source.Timeline != sourceFloor.Timeline ||
		position < floor {
		return PostgresReplicationSource{}, invalidPostgresReplication()
	}
	return cutoff.Source, nil
}

// VerifyPostgresReplicationReplay returns evidence for VerifyFinalData under
// the exact accepted FenceOriginal cutoff. The caller still owns live
// re-observation, source exclusion, and the separately granted promotion.
func VerifyPostgresReplicationReplay(plan Plan, cutover Cutover, inputID string, cutoffBytes []byte,
	candidate PostgresReplicationCandidate,
) ([]byte, workexecution.Input, error) {
	if plan.Operation != ChangeRuntime || cutover.Validate(plan) != nil || cutover.Pending == nil ||
		cutover.Pending.Step != VerifyFinalData || len(cutover.Receipts) != verifyFinalDataIndex {
		return nil, workexecution.Input{}, invalidPostgresReplication()
	}
	effect := *cutover.Pending
	fence := cutover.Receipts[fenceOriginalIndex]
	cutoff, err := decodePostgresReplicationCutoff(plan, fence.Effect, fence.Proof, effect.FinalCommit, cutoffBytes)
	if err != nil || candidate.Runtime != effect.Target || candidate.StreamingFrom != cutoff.Source.Runtime ||
		candidate.Runtime.VolumeID == cutoff.Source.Runtime.VolumeID || candidate.Runtime.Runtime.ID == cutoff.Source.Runtime.Runtime.ID {
		return nil, workexecution.Input{}, invalidPostgresReplication()
	}
	if err := candidate.Replay.ValidateCutoff(cutoff.Source.Identity); err != nil {
		return nil, workexecution.Input{}, err
	}
	return encodePostgresReplicationProof(
		inputID,
		postgresReplicationProof{Effect: effect, Cutoff: cutoff, Candidate: candidate},
	)
}

// OpenPostgresReplicationReplay checks exact proof bytes against the already
// accepted cutoff and the durable VerifyFinalData effect.
func OpenPostgresReplicationReplay(
	plan Plan,
	cutover Cutover,
	reference workexecution.Input,
	encoded, cutoff []byte,
) error {
	if reference.Validate() != nil || len(encoded) == 0 || len(encoded) > maximumPostgresReplicationProofBytes {
		return invalidPostgresReplication()
	}
	var proof postgresReplicationProof
	if json.Unmarshal(encoded, &proof) != nil {
		return invalidPostgresReplication()
	}
	canonical, ref, err := VerifyPostgresReplicationReplay(plan, cutover, reference.ID, cutoff, proof.Candidate)
	if err != nil || ref != reference || !bytes.Equal(canonical, encoded) {
		return invalidPostgresReplication()
	}
	return nil
}

func decodePostgresReplicationCutoff(
	plan Plan,
	effect Effect,
	writerFence, reference workexecution.Input,
	encoded []byte,
) (
	postgresReplicationCutoff, error,
) {
	var zero postgresReplicationCutoff
	planRef, err := plan.Reference()
	if err != nil || plan.Operation != ChangeRuntime || effect.Plan != planRef || effect.Step != FenceOriginal ||
		effect.Sequence != 2 ||
		writerFence.Validate() != nil ||
		reference.Validate() != nil ||
		len(encoded) == 0 ||
		len(encoded) > maximumPostgresReplicationProofBytes ||
		postgresReplicationReference(reference.ID, encoded) != reference {
		return zero, invalidPostgresReplication()
	}
	var cutoff postgresReplicationCutoff
	if json.Unmarshal(encoded, &cutoff) != nil ||
		validatePostgresReplicationCutoff(cutoff, plan, effect, writerFence) != nil {
		return zero, invalidPostgresReplication()
	}
	canonical, _, err := encodePostgresReplicationProof(reference.ID, cutoff)
	if err != nil || !bytes.Equal(canonical, encoded) {
		return zero, invalidPostgresReplication()
	}
	return cutoff, nil
}

func validatePostgresReplicationCutoff(
	cutoff postgresReplicationCutoff,
	plan Plan,
	effect Effect,
	writerFence workexecution.Input,
) error {
	version, err := postgres16protocol.ParseServerVersion(cutoff.Source.ServerVersion)
	if cutoff.Effect != effect || cutoff.WriteFence != writerFence || effect.Target != originalGeneration(plan) ||
		cutoff.Source.Runtime != effect.Target || cutoff.Source.InRecovery || err != nil || version != cutoff.Source.ServerVersion ||
		cutoff.Source.Identity.Validate() != nil {
		return invalidPostgresReplication()
	}
	return nil
}

func encodePostgresReplicationProof[Evidence postgresReplicationCutoff | postgresReplicationProof](
	inputID string,
	proof Evidence,
) (
	[]byte, workexecution.Input, error,
) {
	encoded, err := json.Marshal(proof)
	if err != nil || len(encoded) > maximumPostgresReplicationProofBytes {
		return nil, workexecution.Input{}, invalidPostgresReplication()
	}
	reference := postgresReplicationReference(inputID, encoded)
	if err := reference.Validate(); err != nil {
		return nil, workexecution.Input{}, err
	}
	return encoded, reference, nil
}

func postgresReplicationReference(id string, encoded []byte) workexecution.Input {
	digest := sha256.Sum256(encoded)
	return workexecution.Input{ID: id, SHA256: hex.EncodeToString(digest[:])}
}

func invalidPostgresReplication() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL replication evidence differs from the approved runtime, write fence or WAL cutoff",
	)
}
