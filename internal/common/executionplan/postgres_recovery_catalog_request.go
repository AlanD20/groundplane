package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"path"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const MaximumPostgresRecoveryCatalogRequestBytes = maximumPostgresRecoveryCatalogTargetBytes + 1024 + MaximumPostgresRecoveryCatalogArtifactCiphertext

// PostgresRecoveryCatalogRequest carries durable runtime and intent authority
// without carrying a Compose artifact or any credential material.
type PostgresRecoveryCatalogRequest struct {
	Target                        PostgresRecoveryCatalogTarget
	ReadRevision                  int64
	RuntimeSHA256                 postgres16protocol.Digest
	IntentRevision                int64
	IntentSHA256                  postgres16protocol.Digest
	ManagedAdoptionConsumerSubnet netip.Prefix
}

func EncodePostgresRecoveryCatalogRequest(request PostgresRecoveryCatalogRequest, volumeRoot string) (
	*agentpb.ObservePostgresRecoveryCatalog, error,
) {
	if !request.validRevisions() || request.Target.Validate(volumeRoot) != nil {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	predecessor, err := canonicalPostgresRecoveryCatalogTarget(request.Target, volumeRoot)
	if err != nil {
		return nil, err
	}
	reference, err := postgres16protocol.ParseDigest(request.Target.PriorReference.SHA256)
	if err != nil {
		return nil, err
	}
	subnet := ""
	if request.ManagedAdoptionConsumerSubnet.IsValid() {
		subnet = request.ManagedAdoptionConsumerSubnet.String()
	}
	return &agentpb.ObservePostgresRecoveryCatalog{
		Predecessor: predecessor, RuntimeReferenceId: request.Target.PriorReference.ID, RuntimeReferenceSha256: reference[:],
		ReadRevision: request.ReadRevision, RuntimeSha256: request.RuntimeSHA256[:],
		IntentRevision: request.IntentRevision, IntentSha256: request.IntentSHA256[:],
		ManagedAdoptionConsumerSubnet: subnet,
	}, nil
}

// OpenPostgresRecoveryCatalogRequest is the host-side boundary. It checks
// the binding against the authenticated host and configured storage root.
func OpenPostgresRecoveryCatalogRequest(wire *agentpb.ObservePostgresRecoveryCatalog,
	hostID, volumeRoot string,
) (PostgresRecoveryCatalogRequest, error) {
	request, err := parsePostgresRecoveryCatalogRequest(wire)
	if err != nil {
		return PostgresRecoveryCatalogRequest{}, err
	}
	if request.Target.Predecessor.HostID != hostID ||
		!canonicalPostgresRecoveryCatalogRequest(wire, request, volumeRoot) {
		return PostgresRecoveryCatalogRequest{}, invalidPostgresRecoveryCatalogTarget()
	}
	return request, nil
}

// ValidatePostgresRecoveryCatalogRequest checks the peer message in the
// session router. The receiver still needs to open it against its own root
// and authenticate the retained runtime artifact before running the probe.
func ValidatePostgresRecoveryCatalogRequest(wire *agentpb.ObservePostgresRecoveryCatalog) error {
	_, err := validatedPostgresRecoveryCatalogRequest(wire)
	return err
}

func validatedPostgresRecoveryCatalogRequest(
	wire *agentpb.ObservePostgresRecoveryCatalog,
) (PostgresRecoveryCatalogRequest, error) {
	request, err := parsePostgresRecoveryCatalogRequest(wire)
	if err != nil {
		return PostgresRecoveryCatalogRequest{}, err
	}
	// This root is used solely to validate the wire shape. It must never
	// authorize filesystem reads or actions on behalf of the Controller.
	volumeRoot := path.Dir(path.Dir(path.Dir(request.Target.Predecessor.AuthorizedVolumeDirectory)))
	if !canonicalPostgresRecoveryCatalogRequest(wire, request, volumeRoot) {
		return PostgresRecoveryCatalogRequest{}, invalidPostgresRecoveryCatalogTarget()
	}
	return request, nil
}

func parsePostgresRecoveryCatalogRequest(
	wire *agentpb.ObservePostgresRecoveryCatalog,
) (PostgresRecoveryCatalogRequest, error) {
	var zero PostgresRecoveryCatalogRequest
	if wire == nil || proto.Size(wire) > MaximumPostgresRecoveryCatalogRequestBytes || RejectUnknown(wire) != nil ||
		len(wire.Predecessor) == 0 || len(wire.Predecessor) > maximumPostgresRecoveryCatalogTargetBytes ||
		len(wire.ProtectedArtifact) > MaximumPostgresRecoveryCatalogArtifactCiphertext ||
		!backupCheckpointDigest(wire.RuntimeReferenceSha256) || !backupCheckpointDigest(wire.RuntimeSha256) ||
		!backupCheckpointDigest(wire.IntentSha256) {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	target, err := parsePostgresRecoveryCatalogTarget(wire.Predecessor, workexecution.Input{
		ID: wire.RuntimeReferenceId, SHA256: hex.EncodeToString(wire.RuntimeReferenceSha256),
	})
	if err != nil {
		return zero, err
	}
	request := PostgresRecoveryCatalogRequest{
		Target:       target,
		ReadRevision: wire.ReadRevision, RuntimeSHA256: postgres16protocol.Digest(wire.RuntimeSha256),
		IntentRevision: wire.IntentRevision, IntentSHA256: postgres16protocol.Digest(wire.IntentSha256),
	}
	if text := wire.GetManagedAdoptionConsumerSubnet(); text != "" {
		subnet, err := netip.ParsePrefix(text)
		if err != nil || subnet.String() != text || !ValidManagedPostgresAdoptionSubnet(subnet) {
			return zero, invalidPostgresRecoveryCatalogTarget()
		}
		request.ManagedAdoptionConsumerSubnet = subnet
	}
	if !request.validRevisions() {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	return request, nil
}

func (request PostgresRecoveryCatalogRequest) validRevisions() bool {
	revision := request.Target.Predecessor.ServingRevision
	return revision > 0 && request.IntentRevision > 0 && request.ReadRevision >= revision &&
		request.ReadRevision >= request.Target.Managed.InstallationRevision &&
		(request.Target.Managed == (ManagedPostgresRecoveryCatalogTarget{}) || !request.ManagedAdoptionConsumerSubnet.IsValid()) &&
		request.ReadRevision >= request.IntentRevision && (request.ManagedAdoptionConsumerSubnet == (netip.Prefix{}) ||
		ValidManagedPostgresAdoptionSubnet(request.ManagedAdoptionConsumerSubnet)) && request.RuntimeSHA256 != (postgres16protocol.Digest{}) &&
		request.IntentSHA256 != (postgres16protocol.Digest{})
}

func canonicalPostgresRecoveryCatalogRequest(
	wire *agentpb.ObservePostgresRecoveryCatalog,
	request PostgresRecoveryCatalogRequest,
	volumeRoot string,
) bool {
	if request.Target.Validate(volumeRoot) != nil {
		return false
	}
	encoded, err := canonicalPostgresRecoveryCatalogTarget(request.Target, volumeRoot)
	return err == nil && bytes.Equal(wire.Predecessor, encoded)
}

func postgresRecoveryCatalogRequestDigest(
	requestID string,
	request *agentpb.ObservePostgresRecoveryCatalog,
) ([sha256.Size]byte, error) {
	if ids.Validate(ids.KindOperation, "op_"+requestID) != nil {
		return [sha256.Size]byte{}, invalidPostgresRecoveryCatalogTarget()
	}
	// The ciphertext is randomized and carries a separate connection binding.
	// Correlate replies with the exact request authority and fresh outer nonce.
	metadata := &agentpb.ObservePostgresRecoveryCatalog{Predecessor: request.Predecessor,
		RuntimeReferenceId: request.RuntimeReferenceId, RuntimeReferenceSha256: request.RuntimeReferenceSha256,
		ReadRevision: request.ReadRevision, RuntimeSha256: request.RuntimeSha256,
		IntentRevision: request.IntentRevision, IntentSha256: request.IntentSha256,
		ManagedAdoptionConsumerSubnet: request.GetManagedAdoptionConsumerSubnet()}
	payload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(metadata)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	encoded := append([]byte("groundplane.postgres-recovery-catalog-request.v1\x00"+requestID+"\x00"), payload...)
	return sha256.Sum256(encoded), nil
}
