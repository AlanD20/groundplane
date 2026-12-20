package executionplan

import (
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedAdoptedPostgresCleanupDelivery struct {
	InterruptedPostgresCandidateCleanupDelivery
	Verified         backingchange.Receipt
	VerifiedRevision int64
	Dormant          DormantBackingCandidate
	Shutdown         PostgresShutdownObservation
	PriorRuntime     []byte
	PriorAbsence     []byte
	ManagedEndpoint  *backingchange.ManagedEndpointAuthority
	ManagedInput     workexecution.Input
	ManagedReplay    bool
	Bound            BoundBackingChange
}

const ManagedPostgresDormantCleanupWindow = 2 * time.Minute

func EncodeInterruptedAdoptedPostgresCleanupDelivery(input InterruptedAdoptedPostgresCleanupDelivery) (
	*agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery, error,
) {
	var managedRaw []byte
	var managedWire *agentpb.WorkInputReference
	if input.ManagedEndpoint != nil {
		var err error
		managedRaw, managedWire, err = CaptureManagedEndpointAuthority(input.Plan, *input.ManagedEndpoint)
		if err != nil || managedEndpointInput(managedWire) != input.ManagedInput {
			return nil, invalidBackingChangeDelivery()
		}
	} else if input.ManagedInput != (workexecution.Input{}) || input.ManagedReplay {
		return nil, invalidBackingChangeDelivery()
	}
	cleanup, err := encodeInterruptedPostgresCandidateCleanupDelivery(
		input.InterruptedPostgresCandidateCleanupDelivery,
		managedRaw,
		managedWire,
	)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery{
		Cleanup: cleanup, VerifiedRevision: input.VerifiedRevision,
		Dormant: EncodeDormantBackingCandidate(
			input.Dormant,
		), Shutdown: EncodePostgresShutdownObservation(input.Shutdown),
		ManagedEndpointAuthority: managedRaw, ManagedEndpointInput: managedWire,
		ManagedCleanupReplay: input.ManagedReplay,
	}
	switch {
	case len(input.PriorRuntime) > 0 && len(input.PriorAbsence) == 0:
		wire.Predecessor = &agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery_PriorRuntime{
			PriorRuntime: input.PriorRuntime,
		}
	case len(input.PriorAbsence) > 0 && len(input.PriorRuntime) == 0:
		wire.Predecessor = &agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery_PriorAbsence{
			PriorAbsence: input.PriorAbsence,
		}
	default:
		ClearInterruptedPostgresCandidateCleanupDelivery(cleanup)
		return nil, invalidBackingChangeDelivery()
	}
	opened, err := OpenInterruptedAdoptedPostgresCleanupDelivery(wire, input.Replacement)
	if err != nil || opened.Verified != input.Verified {
		ClearInterruptedPostgresCandidateCleanupDelivery(cleanup)
		return nil, invalidBackingChangeDelivery()
	}
	return proto.CloneOf(wire), nil
}

func OpenInterruptedAdoptedPostgresCleanupDelivery(wire *agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery,
	authenticated workexecution.Identity,
) (InterruptedAdoptedPostgresCleanupDelivery, error) {
	var zero InterruptedAdoptedPostgresCleanupDelivery
	if wire == nil || RejectUnknown(wire) != nil || len(wire.GetCleanup().GetManagedEndpointAuthority()) != 0 ||
		wire.GetCleanup().GetManagedEndpointInput() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	input, bound, err := openInterruptedPostgresCandidateCleanupDelivery(wire.GetCleanup(), authenticated,
		wire.GetManagedEndpointAuthority(), wire.GetManagedEndpointInput())
	verified := wire.GetVerifiedRevision()
	if err != nil || input.Launch.GetPostgres() == nil || verified <= input.LaunchRevision ||
		verified >= input.CleanupGrantRevision {
		return zero, invalidBackingChangeDelivery()
	}
	dormant, err := DecodeDormantBackingCandidate(wire.GetDormant())
	if err != nil {
		return zero, err
	}
	launch := input.Launch.GetPostgres()
	generation, err := ValidateDormantPostgresCandidate(dormant, input.Plan, bound.Runtime, PostgresRecoveryObservation{
		ContainerID: input.Launch.GetContainerId(), PayloadDevice: launch.GetPayloadDevice(), DataInode: launch.GetDataInode(),
	})
	if err != nil {
		return zero, err
	}
	shutdown, err := DecodePostgresShutdownObservation(wire.GetShutdown())
	if err != nil || shutdown.ContainerID != input.Launch.GetContainerId() ||
		shutdown.StartedAt.Before(*input.Forward.StartedAt) ||
		!shutdown.FinishedAt.Before(input.Forward.Deadline) ||
		shutdown.FinishedAt.After(input.RecordedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	priorRuntime, priorAbsence := wire.GetPriorRuntime(), wire.GetPriorAbsence()
	if bound.ManagedEndpoint != nil {
		prior, err := OpenManagedPostgresRestorePrior(priorRuntime, priorAbsence, input.Plan, *bound.ManagedEndpoint,
			bound.Runtime.GetCompose().GetAuthorizedVolumeDir())
		if err != nil {
			return zero, err
		}
		bound.ManagedPredecessorAbsence = prior.Absence
		if prior.Absence == nil {
			bound.ManagedPredecessor = &prior.Topology
		}
	} else {
		if wire.GetManagedCleanupReplay() {
			return zero, invalidBackingChangeDelivery()
		}
		prior, err := OpenBackingInstancePriorForRuntime(priorRuntime, priorAbsence, input.Plan, authenticated.HostID, bound.Runtime.GetCompose())
		if err != nil {
			return zero, err
		}
		bound.Prior, bound.PriorAbsence = prior.Runtime, prior.Absence
	}
	receipt := backingchange.Receipt{Effect: input.CandidateGrant, Observed: generation, Proof: generation.Runtime}
	bound.Cutover, err = bound.Cutover.Acknowledge(input.Plan, receipt)
	if err != nil {
		return zero, err
	}
	bound.VerifiedPostgresCandidate = &dormant
	return InterruptedAdoptedPostgresCleanupDelivery{InterruptedPostgresCandidateCleanupDelivery: input,
		Verified: receipt, VerifiedRevision: verified, Dormant: dormant, Shutdown: shutdown, PriorRuntime: priorRuntime, PriorAbsence: priorAbsence,
		ManagedEndpoint: bound.ManagedEndpoint, ManagedInput: bound.ManagedEndpointInput,
		ManagedReplay: wire.GetManagedCleanupReplay(), Bound: bound}, nil
}

func ClearInterruptedAdoptedPostgresCleanupDelivery(
	wire *agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery,
) {
	ClearInterruptedPostgresCandidateCleanupDelivery(wire.GetCleanup())
	clear(wire.GetPriorRuntime())
	clear(wire.GetPriorAbsence())
}

func EncodeInterruptedAdoptedPostgresCleanupReport(scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	readback InterruptedAdoptedPostgresReadback,
) (*agentpb.BackingChangePostgresInterruptedAdoptedCleanupReport, error) {
	adopted := readback.Adopted
	cleanup, err := EncodeInterruptedPostgresCandidateCleanupReport(
		scope,
		readback.InterruptedPostgresCandidateReadback,
	)
	if err != nil || adopted.ForwardAttemptID != readback.ForwardAttemptID ||
		adopted.CleanupRevision != readback.CleanupGrantRevision ||
		!postgresRollbackWireInstant(adopted.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresInterruptedAdoptedCleanupReport{Cleanup: cleanup,
		VerifiedRevision: adopted.VerifiedRevision, ContainerId: adopted.ContainerID, VolumeId: adopted.VolumeID,
		DockerName: adopted.DockerName, Device: adopted.Device, Inode: adopted.Inode, AdoptedObservedAtUnixNano: adopted.ObservedAt.UnixNano()}
	if _, _, err := OpenInterruptedAdoptedPostgresCleanupReport(wire, interruptedPostgresCleanupReplacement(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedAdoptedPostgresCleanupReport(wire *agentpb.BackingChangePostgresInterruptedAdoptedCleanupReport,
	authenticated workexecution.Identity,
) (workexecution.Attempt, InterruptedAdoptedPostgresReadback, error) {
	var zero InterruptedAdoptedPostgresReadback
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	forward, cleanup, err := OpenInterruptedPostgresCandidateCleanupReport(wire.GetCleanup(), authenticated)
	at := time.Unix(0, wire.GetAdoptedObservedAtUnixNano()).UTC()
	if err != nil || cleanup.RetainedContainerID == "" || wire.GetContainerId() == cleanup.RetainedContainerID ||
		!validPostgresRollbackDigest(
			wire.GetContainerId(),
		) || ids.Validate(ids.KindVolume, wire.GetVolumeId()) != nil ||
		wire.GetDockerName() != "gp_vol_"+strings.ToLower(
			wire.GetVolumeId(),
		) || wire.GetDevice() == 0 || wire.GetInode() == 0 ||
		wire.GetVerifiedRevision() <= cleanup.CandidateGrantRevision || wire.GetVerifiedRevision() >= cleanup.CleanupGrantRevision ||
		!postgresRollbackWireInstant(at) || at.Before(forward.AssignedAt) || at.After(cleanup.ObservedAt) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return forward, InterruptedAdoptedPostgresReadback{InterruptedPostgresCandidateReadback: cleanup,
		Adopted: DormantPostgresRetirementReadback{
			ForwardAttemptID: forward.ID,
			CleanupRevision:  cleanup.CleanupGrantRevision,
			VerifiedRevision: wire.GetVerifiedRevision(),
			ContainerID:      wire.GetContainerId(),
			VolumeID:         wire.GetVolumeId(),
			DockerName:       wire.GetDockerName(),
			Device:           wire.GetDevice(),
			Inode:            wire.GetInode(),
			ObservedAt:       at,
		}}, nil
}

func EncodeInterruptedAdoptedPostgresCleanupAck(report *agentpb.BackingChangePostgresInterruptedAdoptedCleanupReport,
	revision int64,
) (*agentpb.BackingChangePostgresInterruptedAdoptedCleanupAck, error) {
	scope := report.GetCleanup().GetScope()
	if _, _, err := OpenInterruptedAdoptedPostgresCleanupReport(report, interruptedPostgresCleanupReplacement(scope)); err != nil {
		return nil, err
	}
	cleanup, err := EncodeInterruptedPostgresCandidateCleanupAck(report.GetCleanup(), revision)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresInterruptedAdoptedCleanupAck{
		Cleanup:          cleanup,
		VerifiedRevision: report.GetVerifiedRevision(),
	}, nil
}

func OpenInterruptedAdoptedPostgresCleanupAck(ack *agentpb.BackingChangePostgresInterruptedAdoptedCleanupAck,
	expected *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope, verified int64,
) (int64, error) {
	if ack == nil || RejectUnknown(ack) != nil || ack.GetVerifiedRevision() != verified ||
		verified <= expected.GetCandidateGrantRevision() || verified >= expected.GetCleanupGrantRevision() {
		return 0, invalidBackingChangeDelivery()
	}
	return OpenInterruptedPostgresCandidateCleanupAck(ack.GetCleanup(), expected)
}
