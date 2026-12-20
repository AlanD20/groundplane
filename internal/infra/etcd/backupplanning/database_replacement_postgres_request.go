package backupplanning

import (
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// Encode fixes the authorized MVCC runtime and intent in the catalog message.
// The channel owner selects the authenticated Agent process independently.
func (request PostgresDatabaseReplacementCatalogRequest) Encode(
	volumeRoot string,
) (*agentpb.ObservePostgresRecoveryCatalog, error) {
	input := DatabaseReplacementInventoryRequest{ReadRevision: request.ReadRevision, Authority: request.Authority}
	if !validPostgresReplacementAuthority(input) ||
		!postgresReplacementTargetMatches(request.Authority, request.Target) {
		return nil, invalidPostgresReplacementCatalog()
	}
	runtime, runtimeErr := postgres16protocol.ParseDigest(request.Authority.RuntimeSHA256)
	intent, intentErr := postgres16protocol.ParseDigest(request.Authority.IntentSHA256)
	if runtimeErr != nil || intentErr != nil {
		return nil, invalidPostgresReplacementCatalog()
	}
	return executionplan.EncodePostgresRecoveryCatalogRequest(executionplan.PostgresRecoveryCatalogRequest{
		Target: request.Target, ReadRevision: request.ReadRevision, RuntimeSHA256: runtime,
		IntentRevision: request.Authority.IntentRevision, IntentSHA256: intent,
	}, volumeRoot)
}
