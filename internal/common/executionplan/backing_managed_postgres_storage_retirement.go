package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const InterruptedManagedPostgresStorageRetirementExchangeKind = "backing_change_managed_postgres_storage_retirement"

func EncodeInterruptedManagedPostgresStorageRetirementRequest(
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	shutdownRevision, transferRevision, placementRevision int64,
	storage backingchange.PostgresStorageIdentity,
	observedAt time.Time,
) (*agentpb.BackingChangeManagedPostgresStorageRetirementRequest, error) {
	request := &agentpb.BackingChangeManagedPostgresStorageRetirementRequest{
		Scope: proto.CloneOf(scope), ShutdownRevision: shutdownRevision, TransferRevision: transferRevision,
		PlacementRevision: placementRevision, Device: storage.Device, Inode: storage.Inode,
	}
	if !observedAt.IsZero() {
		if observedAt.Location() != time.UTC {
			return nil, invalidBackingChangeDelivery()
		}
		request.ObservedAtUnixNano = observedAt.UnixNano()
	}
	if _, _, _, err := OpenInterruptedManagedPostgresStorageRetirementRequest(request, interruptedPostgresCleanupReplacement(scope)); err != nil {
		return nil, err
	}
	return request, nil
}

func OpenInterruptedManagedPostgresStorageRetirementRequest(
	request *agentpb.BackingChangeManagedPostgresStorageRetirementRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, backingchange.PostgresStorageIdentity, time.Time, error) {
	var zero workexecution.Attempt
	var noStorage backingchange.PostgresStorageIdentity
	if request == nil || RejectUnknown(request) != nil {
		return zero, noStorage, time.Time{}, invalidBackingChangeDelivery()
	}
	scope := request.GetScope()
	forward, err := openInterruptedPostgresCleanupScope(scope, authenticated)
	shutdown, transfer := request.GetShutdownRevision(), request.GetTransferRevision()
	if err != nil || shutdown <= scope.GetCandidateGrantRevision() || transfer <= shutdown ||
		transfer >= scope.GetCleanupGrantRevision() ||
		!validStoppedCleanupPlacement(request.GetPlacementRevision(), transfer, scope.GetCleanupGrantRevision()) {
		return zero, noStorage, time.Time{}, invalidBackingChangeDelivery()
	}
	storage := backingchange.PostgresStorageIdentity{Device: request.GetDevice(), Inode: request.GetInode()}
	if request.GetObservedAtUnixNano() == 0 && storage == noStorage {
		return forward, noStorage, time.Time{}, nil
	}
	observedAt := time.Unix(0, request.GetObservedAtUnixNano()).UTC()
	if !storage.Valid() || !postgresRollbackWireInstant(observedAt) {
		return zero, noStorage, time.Time{}, invalidBackingChangeDelivery()
	}
	return forward, storage, observedAt, nil
}

func EncodeInterruptedManagedPostgresStorageRetirementAck(
	request *agentpb.BackingChangeManagedPostgresStorageRetirementRequest,
	revision int64,
	storage backingchange.PostgresStorageIdentity,
) (*agentpb.BackingChangeManagedPostgresStorageRetirementAck, error) {
	ack := &agentpb.BackingChangeManagedPostgresStorageRetirementAck{
		Accepted: proto.CloneOf(request), RetirementRevision: revision, Device: storage.Device, Inode: storage.Inode,
	}
	if _, _, err := OpenInterruptedManagedPostgresStorageRetirementAck(ack, request, interruptedPostgresCleanupReplacement(request.GetScope())); err != nil {
		return nil, err
	}
	return ack, nil
}

func OpenInterruptedManagedPostgresStorageRetirementAck(ack *agentpb.BackingChangeManagedPostgresStorageRetirementAck,
	request *agentpb.BackingChangeManagedPostgresStorageRetirementRequest, authenticated workexecution.Identity,
) (int64, backingchange.PostgresStorageIdentity, error) {
	var zero backingchange.PostgresStorageIdentity
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAccepted(), request) {
		return 0, zero, invalidBackingChangeDelivery()
	}
	_, observed, _, err := OpenInterruptedManagedPostgresStorageRetirementRequest(request, authenticated)
	if err != nil {
		return 0, zero, err
	}
	revision := ack.GetRetirementRevision()
	storage := backingchange.PostgresStorageIdentity{Device: ack.GetDevice(), Inode: ack.GetInode()}
	if revision == 0 && observed == zero && storage == zero {
		return 0, zero, nil
	}
	if revision <= 0 ||
		!validStoppedCleanupRetirement(revision, request.GetTransferRevision(), request.GetPlacementRevision()) ||
		!storage.Valid() ||
		observed.Valid() && (observed != storage || revision <= request.GetScope().GetCleanupGrantRevision()) {
		return 0, zero, invalidBackingChangeDelivery()
	}
	return revision, storage, nil
}
