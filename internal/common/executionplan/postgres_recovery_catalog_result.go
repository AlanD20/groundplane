package executionplan

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const MaximumPostgresRecoveryCatalogResultBytes = postgres16protocol.MaximumRecoveryCatalogBytes + 1024

// EncodePostgresRecoveryCatalogResult binds safe catalog evidence to the exact
// request on the current authenticated observation session.
func EncodePostgresRecoveryCatalogResult(requestID string, request *agentpb.ObservePostgresRecoveryCatalog,
	observation PostgresRecoveryCatalogObservation,
) (*agentpb.PostgresRecoveryCatalogResult, error) {
	expected, err := validatedPostgresRecoveryCatalogRequest(request)
	if err != nil {
		return nil, err
	}
	if expected.ManagedAdoptionConsumerSubnet.IsValid() {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	if err := observation.Validate(expected.Target); err != nil {
		return nil, err
	}
	catalog, err := json.Marshal(observation.Catalog)
	if err != nil || len(catalog) > postgres16protocol.MaximumRecoveryCatalogBytes {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	digest, err := postgresRecoveryCatalogRequestDigest(requestID, request)
	if err != nil {
		return nil, err
	}
	return &agentpb.PostgresRecoveryCatalogResult{RequestSha256: digest[:], Catalog: catalog,
		DataDevice: observation.Storage.Device, DataInode: observation.Storage.Inode}, nil
}

func UnavailablePostgresRecoveryCatalogResult(requestID string, request *agentpb.ObservePostgresRecoveryCatalog) (
	*agentpb.PostgresRecoveryCatalogResult, error,
) {
	if err := ValidatePostgresRecoveryCatalogRequest(request); err != nil {
		return nil, err
	}
	digest, err := postgresRecoveryCatalogRequestDigest(requestID, request)
	if err != nil {
		return nil, err
	}
	return &agentpb.PostgresRecoveryCatalogResult{RequestSha256: digest[:], Unavailable: true}, nil
}

// ValidatePostgresRecoveryCatalogResult accepts success and explicit
// unavailability as structurally valid replies to this exact operation.
func ValidatePostgresRecoveryCatalogResult(requestID string, request *agentpb.ObservePostgresRecoveryCatalog,
	wire *agentpb.PostgresRecoveryCatalogResult,
) error {
	if request.GetManagedAdoptionConsumerSubnet() != "" {
		_, err := parseManagedPostgresAdoptionResult(requestID, request, wire)
		return err
	}
	_, err := parsePostgresRecoveryCatalogResult(requestID, request, wire)
	return err
}

func OpenPostgresRecoveryCatalogResult(requestID string, request *agentpb.ObservePostgresRecoveryCatalog,
	wire *agentpb.PostgresRecoveryCatalogResult,
) (PostgresRecoveryCatalogObservation, error) {
	observation, err := parsePostgresRecoveryCatalogResult(requestID, request, wire)
	if err != nil {
		return PostgresRecoveryCatalogObservation{}, err
	}
	if wire.Unavailable {
		return PostgresRecoveryCatalogObservation{}, errs.New(
			errs.KindRequestUnavailable,
			"The selected Agent could not verify the PostgreSQL recovery catalog",
		)
	}
	return observation, nil
}

func parsePostgresRecoveryCatalogResult(requestID string, request *agentpb.ObservePostgresRecoveryCatalog,
	wire *agentpb.PostgresRecoveryCatalogResult,
) (PostgresRecoveryCatalogObservation, error) {
	var zero PostgresRecoveryCatalogObservation
	if wire == nil || proto.Size(wire) > MaximumPostgresRecoveryCatalogResultBytes || RejectUnknown(wire) != nil ||
		len(wire.Catalog) > postgres16protocol.MaximumRecoveryCatalogBytes || len(wire.GetManagedAdoption()) != 0 ||
		request.GetManagedAdoptionConsumerSubnet() != "" {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	expected, err := validatedPostgresRecoveryCatalogRequest(request)
	if err != nil {
		return zero, err
	}
	digest, err := postgresRecoveryCatalogRequestDigest(requestID, request)
	if err != nil || subtle.ConstantTimeCompare(wire.RequestSha256, digest[:]) != 1 {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	if wire.Unavailable {
		if len(wire.Catalog) != 0 || wire.DataInode != 0 || wire.DataDevice != 0 {
			return zero, invalidPostgresRecoveryCatalogTarget()
		}
		return zero, nil
	}
	observation := PostgresRecoveryCatalogObservation{Target: expected.Target,
		Storage: backingchange.PostgresStorageIdentity{Device: wire.DataDevice, Inode: wire.DataInode}}
	if json.Unmarshal(wire.Catalog, &observation.Catalog) != nil || observation.Validate(expected.Target) != nil {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	canonical, err := json.Marshal(observation.Catalog)
	if err != nil || !bytes.Equal(canonical, wire.Catalog) {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	return observation, nil
}
