package executionplan

import (
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func OpenInterruptedPostgresLogicalCleanupRequest(request *agentpb.BackingChangePostgresLogicalCleanupRequest,
	actor workexecution.Identity,
) (workexecution.Attempt, error) {
	scope := request.GetScope()
	if request == nil || RejectUnknown(request) != nil ||
		request.GetObservationRevision() <= max(scope.GetLaunchRevision(), scope.GetImportRevision()) {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	return OpenInterruptedPostgresLogicalCandidateScope(scope, actor)
}

func OpenInterruptedPostgresLogicalCleanupGrant(
	wire *agentpb.BackingChangePostgresLogicalCleanupGrant,
	request *agentpb.BackingChangePostgresLogicalCleanupRequest,
	observed InterruptedPostgresLogicalCandidateObservation,
) (InterruptedPostgresLogicalCleanupGrant, error) {
	var zero InterruptedPostgresLogicalCleanupGrant
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetRequest(), request) ||
		wire.GetAdmittedAtUnixNano() <= 0 || wire.GetExpiresAtUnixNano() <= 0 {
		return zero, invalidBackingChangeDelivery()
	}
	grant := InterruptedPostgresLogicalCleanupGrant{
		Observation: observed, ObservationRevision: request.GetObservationRevision(), Revision: wire.GetGrantRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		ExpiresAt: time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(), Replay: wire.GetReplay(),
	}
	if err := grant.Validate(); err != nil {
		return zero, err
	}
	return grant, nil
}

func EncodeInterruptedPostgresLogicalCleanupResult(scope *agentpb.BackingChangePostgresLogicalInterruptionScope,
	result InterruptedPostgresLogicalCleanupResult,
) (*agentpb.BackingChangePostgresLogicalInterruptionReport, error) {
	wire, err := EncodeInterruptedPostgresLogicalCandidateReport(scope, result.Observation)
	if err != nil {
		return nil, err
	}
	wire.CleanupGrantRevision = result.GrantRevision
	wire.SourceRecoveryKeySha256 = result.SourceRecoveryKey[:]
	if _, _, err := OpenInterruptedPostgresLogicalCleanupResult(wire, result.Observation.Actor); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresLogicalCleanupResult(wire *agentpb.BackingChangePostgresLogicalInterruptionReport,
	actor workexecution.Identity,
) (workexecution.Attempt, InterruptedPostgresLogicalCleanupResult, error) {
	var zero InterruptedPostgresLogicalCleanupResult
	forward, observed, err := OpenInterruptedPostgresLogicalCandidateReport(wire, actor)
	if err != nil ||
		wire.GetCleanupGrantRevision() <= max(
			wire.GetScope().GetLaunchRevision(),
			wire.GetScope().GetImportRevision(),
		) ||
		len(wire.GetSourceRecoveryKeySha256()) != sha256.Size ||
		[sha256.Size]byte(wire.GetSourceRecoveryKeySha256()) == ([sha256.Size]byte{}) ||
		observed.State != InterruptedPostgresLogicalCandidateAbsent ||
		observed.StagePresent {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return forward, InterruptedPostgresLogicalCleanupResult{
		Observation:       observed,
		GrantRevision:     wire.GetCleanupGrantRevision(),
		SourceRecoveryKey: [sha256.Size]byte(wire.GetSourceRecoveryKeySha256()),
	}, nil
}
