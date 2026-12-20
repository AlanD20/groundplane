package executionplan

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumManagedPostgresAdoptionEvidenceBytes = 4096

func EncodeManagedPostgresAdoptionResult(requestID string, request *agentpb.ObservePostgresRecoveryCatalog,
	observation ManagedPostgresAdoptionPreflight,
) (*agentpb.PostgresRecoveryCatalogResult, error) {
	expected, err := validatedPostgresRecoveryCatalogRequest(request)
	if err != nil || observation.Validate(expected.Target, expected.ManagedAdoptionConsumerSubnet) != nil {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	payload, err := json.Marshal(observation)
	if err != nil || len(payload) > maximumManagedPostgresAdoptionEvidenceBytes {
		return nil, invalidPostgresRecoveryCatalogTarget()
	}
	digest, err := postgresRecoveryCatalogRequestDigest(requestID, request)
	if err != nil {
		return nil, err
	}
	return &agentpb.PostgresRecoveryCatalogResult{RequestSha256: digest[:], ManagedAdoption: payload}, nil
}

func OpenManagedPostgresAdoptionResult(requestID string, request *agentpb.ObservePostgresRecoveryCatalog,
	wire *agentpb.PostgresRecoveryCatalogResult, authenticated workexecution.Identity,
) (ManagedPostgresAdoptionPreflight, error) {
	proof, err := parseManagedPostgresAdoptionResult(requestID, request, wire)
	if err != nil {
		return ManagedPostgresAdoptionPreflight{}, err
	}
	if wire.GetUnavailable() {
		return ManagedPostgresAdoptionPreflight{}, errs.New(
			errs.KindRequestUnavailable,
			"The selected Agent could not verify the PostgreSQL adoption source",
		)
	}
	if proof.Actor != authenticated {
		return ManagedPostgresAdoptionPreflight{}, invalidPostgresRecoveryCatalogTarget()
	}
	return proof, nil
}

func parseManagedPostgresAdoptionResult(requestID string, request *agentpb.ObservePostgresRecoveryCatalog,
	wire *agentpb.PostgresRecoveryCatalogResult,
) (ManagedPostgresAdoptionPreflight, error) {
	var zero ManagedPostgresAdoptionPreflight
	if wire == nil || proto.Size(wire) > maximumManagedPostgresAdoptionEvidenceBytes+1024 ||
		RejectUnknown(wire) != nil ||
		len(wire.GetCatalog()) != 0 ||
		wire.GetDataDevice() != 0 ||
		wire.GetDataInode() != 0 {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	expected, err := validatedPostgresRecoveryCatalogRequest(request)
	if err != nil || !expected.ManagedAdoptionConsumerSubnet.IsValid() {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	digest, err := postgresRecoveryCatalogRequestDigest(requestID, request)
	if err != nil || subtle.ConstantTimeCompare(wire.GetRequestSha256(), digest[:]) != 1 {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	if wire.GetUnavailable() && len(wire.GetManagedAdoption()) == 0 {
		return zero, nil
	}
	var proof ManagedPostgresAdoptionPreflight
	raw := wire.GetManagedAdoption()
	if wire.GetUnavailable() || len(raw) > maximumManagedPostgresAdoptionEvidenceBytes ||
		json.Unmarshal(raw, &proof) != nil ||
		proof.Validate(expected.Target, expected.ManagedAdoptionConsumerSubnet) != nil {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	canonical, err := json.Marshal(proof)
	if err != nil || !bytes.Equal(canonical, raw) {
		return zero, invalidPostgresRecoveryCatalogTarget()
	}
	return proof, nil
}
