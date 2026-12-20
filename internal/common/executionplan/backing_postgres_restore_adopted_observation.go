package executionplan

import (
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InterruptedPostgresAdoptedObservation struct {
	ShutdownRevision        int64
	InspectionGrantRevision int64
	Dormant                 DormantBackingCandidate
	PriorReference          workexecution.Input
	PriorData               backingchange.PostgresStorageIdentity
	ObservedAt              time.Time
}

func EncodeInterruptedPostgresAdoptedObservation(
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	observation InterruptedPostgresAdoptedObservation,
) (*agentpb.BackingChangePostgresInterruptedAdoptedObservation, error) {
	wire, err := encodeInterruptedPostgresAdoptionEvidence(observation)
	if err != nil {
		return nil, err
	}
	wire.Scope = scope
	if _, _, err := OpenInterruptedPostgresAdoptedObservation(wire, interruptedPostgresCleanupReplacement(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func encodeInterruptedPostgresAdoptionEvidence(observation InterruptedPostgresAdoptedObservation) (
	*agentpb.BackingChangePostgresInterruptedAdoptedObservation, error,
) {
	digest, err := hex.DecodeString(observation.PriorReference.SHA256)
	if err != nil || !postgresRollbackWireInstant(observation.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresInterruptedAdoptedObservation{
		ShutdownRevision: observation.ShutdownRevision, InspectionGrantRevision: observation.InspectionGrantRevision,
		Dormant: EncodeDormantBackingCandidate(observation.Dormant),
		PriorRuntime: &agentpb.WorkInputReference{
			InputId: observation.PriorReference.ID, Sha256: digest,
		},
		PriorDataDevice: observation.PriorData.Device, PriorDataInode: observation.PriorData.Inode,
		ObservedAtUnixNano: observation.ObservedAt.UnixNano(),
	}
	return wire, nil
}

func OpenInterruptedPostgresAdoptedObservation(
	wire *agentpb.BackingChangePostgresInterruptedAdoptedObservation,
	authenticated workexecution.Identity,
) (workexecution.Attempt, InterruptedPostgresAdoptedObservation, error) {
	var zero InterruptedPostgresAdoptedObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	scope := wire.GetScope()
	forward, err := openInterruptedPostgresCleanupScope(scope, authenticated)
	if err != nil || wire.GetShutdownRevision() <= scope.GetCandidateGrantRevision() ||
		wire.GetInspectionGrantRevision() != scope.GetCleanupGrantRevision() {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	observed, err := decodeInterruptedPostgresAdoptionEvidence(wire)
	return forward, observed, err
}

func decodeInterruptedPostgresAdoptionEvidence(wire *agentpb.BackingChangePostgresInterruptedAdoptedObservation) (
	InterruptedPostgresAdoptedObservation, error,
) {
	var zero InterruptedPostgresAdoptedObservation
	dormant, err := DecodeDormantBackingCandidate(wire.GetDormant())
	if err != nil {
		return zero, err
	}
	reference := wire.GetPriorRuntime()
	prior := workexecution.Input{ID: reference.GetInputId(), SHA256: hex.EncodeToString(reference.GetSha256())}
	storage := backingchange.PostgresStorageIdentity{Device: wire.GetPriorDataDevice(), Inode: wire.GetPriorDataInode()}
	observedAt := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	if prior.Validate() != nil || !storage.Valid() || !postgresRollbackWireInstant(observedAt) ||
		wire.GetShutdownRevision() <= 0 || wire.GetInspectionGrantRevision() <= wire.GetShutdownRevision() ||
		(storage.Device == dormant.DataDevice && storage.Inode == dormant.DataInode) {
		return zero, invalidBackingChangeDelivery()
	}
	return InterruptedPostgresAdoptedObservation{
		ShutdownRevision: wire.GetShutdownRevision(), InspectionGrantRevision: wire.GetInspectionGrantRevision(),
		Dormant: dormant, PriorReference: prior, PriorData: storage, ObservedAt: observedAt,
	}, nil
}
