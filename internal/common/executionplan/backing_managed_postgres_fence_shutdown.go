package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodeInterruptedManagedPostgresFenceShutdownRequest(
	wireScope *agentpb.BackingChangeManagedPostgresFenceInterruptedScope,
	observedAt time.Time,
) (*agentpb.BackingChangeManagedPostgresFenceShutdownRequest, error) {
	request := &agentpb.BackingChangeManagedPostgresFenceShutdownRequest{
		Scope: proto.CloneOf(wireScope), ObservedAtUnixNano: observedAt.UnixNano(),
	}
	if observedAt.Location() != time.UTC {
		return nil, invalidBackingChangeDelivery()
	}
	if _, _, err := OpenInterruptedManagedPostgresFenceShutdownRequest(request, interruptedManagedPostgresFenceIdentity(wireScope)); err != nil {
		return nil, err
	}
	return request, nil
}

func OpenInterruptedManagedPostgresFenceShutdownRequest(wire *agentpb.BackingChangeManagedPostgresFenceShutdownRequest,
	authenticated workexecution.Identity,
) (InterruptedManagedPostgresFenceScope, time.Time, error) {
	var zero InterruptedManagedPostgresFenceScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, time.Time{}, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedManagedPostgresFenceScope(wire.GetScope(), authenticated)
	observedAt := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	if err != nil || scope.DisableRevision == 0 || scope.ShutdownRevision != 0 ||
		!postgresRollbackWireInstant(observedAt) || observedAt.Before(scope.DisableAt) {
		return zero, time.Time{}, invalidBackingChangeDelivery()
	}
	return scope, observedAt, nil
}

func EncodeInterruptedManagedPostgresFenceShutdownAck(request *agentpb.BackingChangeManagedPostgresFenceShutdownRequest,
	fresh bool, readback *agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery,
) (*agentpb.BackingChangeManagedPostgresFenceShutdownAck, error) {
	wire := &agentpb.BackingChangeManagedPostgresFenceShutdownAck{
		Accepted: proto.CloneOf(request), Fresh: fresh, Readback: readback,
	}
	if _, _, err := OpenInterruptedManagedPostgresFenceShutdownAck(wire, request, interruptedManagedPostgresFenceIdentity(request.GetScope())); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedManagedPostgresFenceShutdownAck(wire *agentpb.BackingChangeManagedPostgresFenceShutdownAck,
	expected *agentpb.BackingChangeManagedPostgresFenceShutdownRequest, authenticated workexecution.Identity,
) (bool, *agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(expected, wire.GetAccepted()) {
		return false, nil, invalidBackingChangeDelivery()
	}
	scope, observedAt, err := OpenInterruptedManagedPostgresFenceShutdownRequest(expected, authenticated)
	if err != nil {
		return false, nil, err
	}
	next, _, _, err := OpenInterruptedManagedPostgresFenceDelivery(wire.GetReadback(), authenticated)
	if err != nil || !workexecution.SameAssignment(scope.Forward, next.Forward) ||
		!scope.Forward.StartedAt.Equal(*next.Forward.StartedAt) || scope.GrantRevision != next.GrantRevision ||
		scope.DisableRevision != next.DisableRevision || !scope.DisableAt.Equal(next.DisableAt) ||
		next.ShutdownRevision <= scope.DisableRevision || next.ShutdownAt.Before(observedAt) ||
		!next.ShutdownExpiresAt.Equal(next.ShutdownAt.Add(ManagedPostgresFenceShutdownWindow)) {
		return false, nil, invalidBackingChangeDelivery()
	}
	return wire.GetFresh(), wire.GetReadback(), nil
}

func ClearInterruptedManagedPostgresFenceShutdownAck(wire *agentpb.BackingChangeManagedPostgresFenceShutdownAck) {
	ClearInterruptedManagedPostgresFenceDelivery(wire.GetReadback())
}

// ValidManagedPostgresFenceWindow checks the physical stop against its
// original attempt window or the exact replacement admission window.
func ValidManagedPostgresFenceWindow(forward workexecution.Attempt, finishedAt, shutdownAt, expiresAt time.Time) bool {
	if forward.StartedAt == nil || finishedAt.Before(*forward.StartedAt) {
		return false
	}
	if shutdownAt.IsZero() && expiresAt.IsZero() {
		return finishedAt.Before(forward.Deadline)
	}
	return !shutdownAt.IsZero() && shutdownAt.Location() == time.UTC && expiresAt.Location() == time.UTC &&
		!shutdownAt.Before(*forward.StartedAt) && expiresAt.Equal(shutdownAt.Add(ManagedPostgresFenceShutdownWindow)) &&
		!finishedAt.Before(shutdownAt) && finishedAt.Before(expiresAt)
}
