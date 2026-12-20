package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedPostgresStoppedCleanupDelivery struct {
	InterruptedPostgresCandidateCleanupDelivery
	Shutdown            PostgresShutdownObservation
	ShutdownRevision    int64
	TransferRevision    int64
	PlacementRevision   int64
	PlacementAdmittedAt time.Time
	DormantRevision     int64
	Dormant             *DormantBackingCandidate
	PriorRuntime        []byte
	PriorAbsence        []byte
	InspectAdoption     bool
	Observation         *InterruptedPostgresAdoptedObservation
	ObservationRevision int64
}

type InterruptedPostgresStoppedReadback struct {
	InterruptedPostgresCandidateReadback
	ShutdownRevision          int64
	TransferRevision          int64
	PlacementRevision         int64
	RetirementRevision        int64
	AdoptionDestinationAbsent bool
}

func EncodeInterruptedPostgresStoppedCleanupDelivery(input InterruptedPostgresStoppedCleanupDelivery) (
	*agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery, error,
) {
	cleanup, err := EncodeInterruptedPostgresCandidateCleanupDelivery(input.InterruptedPostgresCandidateCleanupDelivery)
	if err != nil {
		return nil, err
	}
	defer ClearInterruptedPostgresCandidateCleanupDelivery(cleanup)
	wire := &agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery{
		Cleanup: cleanup, Shutdown: EncodePostgresShutdownObservation(input.Shutdown), ShutdownRevision: input.ShutdownRevision,
		TransferRevision: input.TransferRevision, PlacementRevision: input.PlacementRevision,
		InspectAdoption: input.InspectAdoption, ObservationRevision: input.ObservationRevision,
		DormantRevision: input.DormantRevision,
	}
	if input.Dormant != nil {
		wire.Dormant = EncodeDormantBackingCandidate(*input.Dormant)
	}
	if !input.PlacementAdmittedAt.IsZero() {
		if input.PlacementAdmittedAt.Location() != time.UTC {
			return nil, invalidBackingChangeDelivery()
		}
		wire.PlacementAdmittedAtUnixNano = input.PlacementAdmittedAt.UnixNano()
	}
	if input.Observation != nil {
		wire.RecoveredAdoption, err = encodeInterruptedPostgresAdoptionEvidence(*input.Observation)
		if err != nil {
			return nil, err
		}
	}
	switch {
	case len(input.PriorRuntime) > 0 && len(input.PriorAbsence) == 0:
		wire.Predecessor = &agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery_PriorRuntime{
			PriorRuntime: input.PriorRuntime,
		}
	case len(input.PriorAbsence) > 0 && len(input.PriorRuntime) == 0:
		wire.Predecessor = &agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery_PriorAbsence{
			PriorAbsence: input.PriorAbsence,
		}
	default:
		return nil, invalidBackingChangeDelivery()
	}
	if _, err := OpenInterruptedPostgresStoppedCleanupDelivery(wire, input.Replacement); err != nil {
		return nil, err
	}
	return proto.CloneOf(wire), nil
}

func OpenInterruptedPostgresStoppedCleanupDelivery(wire *agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery,
	authenticated workexecution.Identity,
) (InterruptedPostgresStoppedCleanupDelivery, error) {
	var zero InterruptedPostgresStoppedCleanupDelivery
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	cleanup, bound, err := openInterruptedPostgresCandidateCleanupDelivery(wire.GetCleanup(), authenticated, nil, nil)
	revision := wire.GetShutdownRevision()
	transfer := wire.GetTransferRevision()
	placement := wire.GetPlacementRevision()
	dormantRevision := wire.GetDormantRevision()
	if err != nil || cleanup.Launch.GetPostgres() == nil ||
		revision <= cleanup.LaunchRevision || revision >= cleanup.CleanupGrantRevision ||
		!validStoppedCleanupTransfer(transfer, revision, cleanup.CleanupGrantRevision) ||
		!validStoppedCleanupPlacement(placement, transfer, cleanup.CleanupGrantRevision) ||
		transfer != 0 && cleanup.Plan.Mode != backingchange.Managed ||
		(wire.GetDormant() == nil) != (dormantRevision == 0) ||
		dormantRevision != 0 &&
			(placement == 0 || dormantRevision <= placement || dormantRevision >= cleanup.CleanupGrantRevision) {
		return zero, invalidBackingChangeDelivery()
	}
	shutdown, err := DecodePostgresShutdownObservation(wire.GetShutdown())
	if err != nil || shutdown.ContainerID != cleanup.Launch.GetContainerId() ||
		shutdown.StartedAt.Before(
			*cleanup.Forward.StartedAt,
		) || !shutdown.FinishedAt.Before(cleanup.Forward.Deadline) ||
		shutdown.FinishedAt.After(cleanup.RecordedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	var admittedAt time.Time
	if placement != 0 {
		admittedAt = time.Unix(0, wire.GetPlacementAdmittedAtUnixNano()).UTC()
		if !postgresRollbackWireInstant(admittedAt) || admittedAt.Before(shutdown.FinishedAt) ||
			!admittedAt.Before(cleanup.Forward.Deadline) || admittedAt.After(cleanup.RecordedAt) {
			return zero, invalidBackingChangeDelivery()
		}
	} else if wire.GetPlacementAdmittedAtUnixNano() != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	runtime := bound.Runtime
	priorRuntime, priorAbsence := wire.GetPriorRuntime(), wire.GetPriorAbsence()
	delivery := InterruptedPostgresStoppedCleanupDelivery{
		InterruptedPostgresCandidateCleanupDelivery: cleanup,
		Shutdown: shutdown, ShutdownRevision: revision, TransferRevision: transfer,
		PlacementRevision: placement, PlacementAdmittedAt: admittedAt, PriorRuntime: priorRuntime, PriorAbsence: priorAbsence,
		DormantRevision: dormantRevision,
		InspectAdoption: wire.GetInspectAdoption(), ObservationRevision: wire.GetObservationRevision(),
	}
	observation := wire.GetRecoveredAdoption()
	if cleanup.Plan.Mode == backingchange.Managed {
		if bound.ManagedEndpoint == nil || delivery.InspectAdoption || delivery.ObservationRevision != 0 ||
			observation != nil {
			return zero, invalidBackingChangeDelivery()
		}
		prior, err := OpenManagedPostgresRestorePrior(priorRuntime, priorAbsence, cleanup.Plan, *bound.ManagedEndpoint,
			runtime.GetCompose().GetAuthorizedVolumeDir())
		original := prior.Topology
		launch := cleanup.Launch.GetPostgres()
		if err != nil || cleanup.Launch.GetContainerId() == original.Primary.ContainerID ||
			cleanup.Launch.GetContainerId() == original.Proxy.ContainerID ||
			original.PrimaryStorage == (backingchange.PostgresStorageIdentity{Device: launch.GetPayloadDevice(), Inode: launch.GetDataInode()}) {
			return zero, invalidBackingChangeDelivery()
		}
		if dormantRevision != 0 {
			dormant, err := DecodeDormantBackingCandidate(wire.GetDormant())
			if err != nil || prior.Absence == nil || dormant.ContainerID == original.Primary.ContainerID ||
				dormant.ContainerID == original.Proxy.ContainerID {
				return zero, invalidBackingChangeDelivery()
			}
			if _, err := ValidateDormantPostgresCandidate(dormant, cleanup.Plan, runtime, PostgresRecoveryObservation{
				ContainerID: cleanup.Launch.GetContainerId(), PayloadDevice: launch.GetPayloadDevice(), DataInode: launch.GetDataInode(),
			}); err != nil {
				return zero, err
			}
			delivery.Dormant = &dormant
		}
		return delivery, nil
	}
	prior, err := OpenBackingInstancePriorForRuntime(
		priorRuntime,
		priorAbsence,
		cleanup.Plan,
		authenticated.HostID,
		runtime.GetCompose(),
	)
	if err != nil {
		return zero, err
	}
	if observation == nil {
		if delivery.ObservationRevision != 0 || (delivery.InspectAdoption && prior.Runtime == nil) {
			return zero, invalidBackingChangeDelivery()
		}
		return delivery, nil
	}
	if delivery.InspectAdoption || prior.Runtime == nil || cleanup.Plan.PriorRuntime == nil ||
		observation.GetScope() != nil ||
		delivery.ObservationRevision <= observation.GetInspectionGrantRevision() ||
		delivery.ObservationRevision >= cleanup.CleanupGrantRevision {
		return zero, invalidBackingChangeDelivery()
	}
	observed, err := decodeInterruptedPostgresAdoptionEvidence(observation)
	if err != nil || observed.ShutdownRevision != revision || observed.PriorReference != *cleanup.Plan.PriorRuntime ||
		observed.ObservedAt.Before(shutdown.FinishedAt) || observed.ObservedAt.After(cleanup.RecordedAt) ||
		observed.Dormant.DataVolumeID == cleanup.Plan.PriorVolume {
		return zero, invalidBackingChangeDelivery()
	}
	launch := cleanup.Launch.GetPostgres()
	if _, err := ValidateDormantPostgresCandidate(observed.Dormant, cleanup.Plan, runtime, PostgresRecoveryObservation{
		ContainerID: cleanup.Launch.GetContainerId(), PayloadDevice: launch.GetPayloadDevice(), DataInode: launch.GetDataInode(),
	}); err != nil {
		return zero, err
	}
	delivery.Observation = &observed
	return delivery, nil
}

func ClearInterruptedPostgresStoppedCleanupDelivery(
	wire *agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery,
) {
	ClearInterruptedPostgresCandidateCleanupDelivery(wire.GetCleanup())
	clear(wire.GetPriorRuntime())
	clear(wire.GetPriorAbsence())
}

func EncodeInterruptedPostgresStoppedCleanupReport(scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	readback InterruptedPostgresStoppedReadback,
) (*agentpb.BackingChangePostgresInterruptedStoppedCleanupReport, error) {
	cleanup, err := EncodeInterruptedPostgresCandidateCleanupReport(
		scope,
		readback.InterruptedPostgresCandidateReadback,
	)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresInterruptedStoppedCleanupReport{
		Cleanup: cleanup, ShutdownRevision: readback.ShutdownRevision, TransferRevision: readback.TransferRevision,
		PlacementRevision: readback.PlacementRevision, RetirementRevision: readback.RetirementRevision,
		AdoptionDestinationAbsent: readback.AdoptionDestinationAbsent,
	}
	if _, _, err := OpenInterruptedPostgresStoppedCleanupReport(wire, interruptedPostgresCleanupReplacement(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresStoppedCleanupReport(wire *agentpb.BackingChangePostgresInterruptedStoppedCleanupReport,
	authenticated workexecution.Identity,
) (workexecution.Attempt, InterruptedPostgresStoppedReadback, error) {
	var zero InterruptedPostgresStoppedReadback
	if wire == nil || RejectUnknown(wire) != nil || !wire.GetAdoptionDestinationAbsent() {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	forward, cleanup, err := OpenInterruptedPostgresCandidateCleanupReport(wire.GetCleanup(), authenticated)
	revision := wire.GetShutdownRevision()
	transfer := wire.GetTransferRevision()
	placement := wire.GetPlacementRevision()
	retirement := wire.GetRetirementRevision()
	if err != nil || cleanup.RetainedContainerID == "" || revision <= cleanup.CandidateGrantRevision ||
		revision >= cleanup.CleanupGrantRevision ||
		!validStoppedCleanupTransfer(transfer, revision, cleanup.CleanupGrantRevision) ||
		!validStoppedCleanupPlacement(placement, transfer, cleanup.CleanupGrantRevision) ||
		!validStoppedCleanupRetirement(retirement, transfer, placement) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return forward, InterruptedPostgresStoppedReadback{
		InterruptedPostgresCandidateReadback: cleanup, ShutdownRevision: revision, TransferRevision: transfer,
		PlacementRevision: placement, RetirementRevision: retirement, AdoptionDestinationAbsent: true,
	}, nil
}

func EncodeInterruptedPostgresStoppedCleanupAck(report *agentpb.BackingChangePostgresInterruptedStoppedCleanupReport,
	revision int64,
) (*agentpb.BackingChangePostgresInterruptedStoppedCleanupAck, error) {
	scope := report.GetCleanup().GetScope()
	if _, _, err := OpenInterruptedPostgresStoppedCleanupReport(report, interruptedPostgresCleanupReplacement(scope)); err != nil {
		return nil, err
	}
	cleanup, err := EncodeInterruptedPostgresCandidateCleanupAck(report.GetCleanup(), revision)
	if err != nil {
		return nil, err
	}
	if revision <= report.GetRetirementRevision() {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresInterruptedStoppedCleanupAck{
		Cleanup: cleanup, ShutdownRevision: report.GetShutdownRevision(), TransferRevision: report.GetTransferRevision(),
		PlacementRevision: report.GetPlacementRevision(), RetirementRevision: report.GetRetirementRevision(),
	}, nil
}

func OpenInterruptedPostgresStoppedCleanupAck(
	ack *agentpb.BackingChangePostgresInterruptedStoppedCleanupAck,
	expected *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	shutdownRevision, transferRevision, placementRevision, retirementRevision int64,
) (int64, error) {
	if ack == nil || RejectUnknown(ack) != nil || ack.GetShutdownRevision() != shutdownRevision ||
		ack.GetTransferRevision() != transferRevision || ack.GetPlacementRevision() != placementRevision ||
		ack.GetRetirementRevision() != retirementRevision ||
		shutdownRevision <= expected.GetCandidateGrantRevision() || shutdownRevision >= expected.GetCleanupGrantRevision() ||
		!validStoppedCleanupTransfer(transferRevision, shutdownRevision, expected.GetCleanupGrantRevision()) ||
		!validStoppedCleanupPlacement(placementRevision, transferRevision, expected.GetCleanupGrantRevision()) ||
		!validStoppedCleanupRetirement(
			retirementRevision,
			transferRevision,
			placementRevision,
		) || ack.GetCleanup().GetReceiptRevision() <= retirementRevision {
		return 0, invalidBackingChangeDelivery()
	}
	return OpenInterruptedPostgresCandidateCleanupAck(ack.GetCleanup(), expected)
}

func validStoppedCleanupPlacement(placementRevision, transferRevision, cleanupRevision int64) bool {
	return placementRevision == 0 ||
		transferRevision > 0 && placementRevision > transferRevision && placementRevision < cleanupRevision
}

func validStoppedCleanupRetirement(retirementRevision, transferRevision, placementRevision int64) bool {
	return retirementRevision == 0 && placementRevision == 0 ||
		transferRevision > 0 && retirementRevision > max(transferRevision, placementRevision)
}

func validStoppedCleanupTransfer(transferRevision, shutdownRevision, cleanupRevision int64) bool {
	return transferRevision == 0 || transferRevision > shutdownRevision && transferRevision < cleanupRevision
}
