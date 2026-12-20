package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const MaximumPostgresRecoveryCatalogArtifactCiphertext = MaximumPlanBytes + (16 << 10)

// BindPostgresRecoveryCatalogArtifact prepares the bounded plaintext for
// in-memory sealing to the current authenticated connection's recipient.
func BindPostgresRecoveryCatalogArtifact(requestID string, wire *agentpb.ObservePostgresRecoveryCatalog,
	executor workexecution.Identity, process [16]byte, artifact []byte,
) ([]byte, error) {
	binding, err := postgresRecoveryCatalogArtifactBinding(requestID, wire, executor, process, artifact)
	if err != nil {
		return nil, err
	}
	plaintext := make([]byte, sha256.Size+len(artifact))
	copy(plaintext, binding[:])
	copy(plaintext[sha256.Size:], artifact)
	return plaintext, nil
}

// OpenBoundPostgresRecoveryCatalogArtifact validates the decrypted envelope.
// The returned artifact aliases the caller's owned plaintext buffer.
func OpenBoundPostgresRecoveryCatalogArtifact(requestID string, wire *agentpb.ObservePostgresRecoveryCatalog,
	executor workexecution.Identity, process [16]byte, plaintext []byte,
) ([]byte, error) {
	if len(plaintext) <= sha256.Size || len(plaintext) > MaximumPlanBytes+sha256.Size {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	artifact := plaintext[sha256.Size:]
	binding, err := postgresRecoveryCatalogArtifactBinding(requestID, wire, executor, process, artifact)
	if err != nil || !bytes.Equal(plaintext[:sha256.Size], binding[:]) {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	return artifact, nil
}

func postgresRecoveryCatalogArtifactBinding(requestID string, wire *agentpb.ObservePostgresRecoveryCatalog,
	executor workexecution.Identity, process [16]byte, artifact []byte,
) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	request, err := validatedPostgresRecoveryCatalogRequest(wire)
	if err != nil || executor.Validate() != nil || executor.Executor != workexecution.Agent ||
		executor.HostID != request.Target.Predecessor.HostID || process == [16]byte{} ||
		len(artifact) == 0 || len(artifact) > MaximumPlanBytes {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	artifactDigest := sha256.Sum256(artifact)
	if hex.EncodeToString(artifactDigest[:]) != request.Target.Predecessor.AppliedArtifactSHA256 {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	requestDigest, err := postgresRecoveryCatalogRequestDigest(requestID, wire)
	if err != nil {
		return zero, err
	}
	identity, err := json.Marshal(executor)
	if err != nil {
		return zero, err
	}
	digest := sha256.New()
	digest.Write([]byte("groundplane.postgres-recovery-catalog-artifact.v1\x00"))
	digest.Write(requestDigest[:])
	digest.Write(process[:])
	digest.Write(artifactDigest[:])
	digest.Write(identity)
	return [sha256.Size]byte(digest.Sum(nil)), nil
}
