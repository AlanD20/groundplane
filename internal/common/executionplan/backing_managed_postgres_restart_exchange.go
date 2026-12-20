package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodeManagedPostgresRestartActionRequest(wireScope *agentpb.BackingChangeManagedPostgresRestartScope,
	before *ManagedPostgresRestartObservation,
) (*agentpb.BackingChangeManagedPostgresRestartActionRequest, error) {
	scope, err := openManagedPostgresRestartScope(wireScope, managedPostgresRestartWireActor(wireScope.GetRequest()))
	if err != nil {
		return nil, err
	}
	request := &agentpb.BackingChangeManagedPostgresRestartActionRequest{Scope: proto.CloneOf(wireScope)}
	if before != nil {
		if !scope.matchesObservation(*before) {
			return nil, invalidBackingChangeDelivery()
		}
		request.Before = encodeManagedPostgresRestartObservation(*before)
	}
	return request, nil
}

func OpenManagedPostgresRestartActionRequest(wire *agentpb.BackingChangeManagedPostgresRestartActionRequest,
	authenticated workexecution.Identity,
) (ManagedPostgresRestartScope, *ManagedPostgresRestartObservation, error) {
	var zero ManagedPostgresRestartScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openManagedPostgresRestartScope(wire.GetScope(), authenticated)
	if err != nil {
		return zero, nil, err
	}
	if wire.GetBefore() == nil {
		return scope, nil, nil
	}
	observed, err := openManagedPostgresRestartObservation(wire.GetBefore())
	if err != nil || !scope.matchesObservation(observed) {
		return zero, nil, invalidBackingChangeDelivery()
	}
	return scope, &observed, nil
}

func EncodeManagedPostgresRestartGrant(
	request *agentpb.BackingChangeManagedPostgresRestartActionRequest,
	grant ManagedPostgresRestartGrant,
) (
	*agentpb.BackingChangeManagedPostgresRestartGrant, error,
) {
	wire := &agentpb.BackingChangeManagedPostgresRestartGrant{Request: proto.CloneOf(request), Revision: grant.Revision,
		Replay: grant.Replay, Absent: grant.Absent}
	if grant.Revision != 0 {
		if !postgresRollbackWireInstant(grant.AdmittedAt) || !postgresRollbackWireInstant(grant.ExpiresAt) ||
			grant.AdmittedAt.Location() != time.UTC || grant.ExpiresAt.Location() != time.UTC {
			return nil, invalidBackingChangeDelivery()
		}
		wire.AdmittedAtUnixNano, wire.ExpiresAtUnixNano = grant.AdmittedAt.UnixNano(), grant.ExpiresAt.UnixNano()
	} else if !grant.AdmittedAt.IsZero() || !grant.ExpiresAt.IsZero() {
		return nil, invalidBackingChangeDelivery()
	}
	if _, err := OpenManagedPostgresRestartGrant(wire, request); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRestartGrant(wire *agentpb.BackingChangeManagedPostgresRestartGrant,
	expectedRequest *agentpb.BackingChangeManagedPostgresRestartActionRequest,
) (ManagedPostgresRestartGrant, error) {
	var zero ManagedPostgresRestartGrant
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetRequest(), expectedRequest) {
		return zero, invalidBackingChangeDelivery()
	}
	scope, before, err := OpenManagedPostgresRestartActionRequest(expectedRequest,
		managedPostgresRestartWireActor(expectedRequest.GetScope().GetRequest()))
	if err != nil {
		return zero, err
	}
	if wire.GetAbsent() {
		if before != nil || wire.GetReplay() || wire.GetRevision() != 0 ||
			wire.GetAdmittedAtUnixNano() != 0 || wire.GetExpiresAtUnixNano() != 0 {
			return zero, invalidBackingChangeDelivery()
		}
		return ManagedPostgresRestartGrant{Absent: true}, nil
	}
	if wire.GetRevision() <= scope.Basis.ServingRevision || wire.GetAdmittedAtUnixNano() <= 0 ||
		wire.GetExpiresAtUnixNano() <= wire.GetAdmittedAtUnixNano() {
		return zero, invalidBackingChangeDelivery()
	}
	grant := ManagedPostgresRestartGrant{
		Revision:   wire.GetRevision(),
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).UTC(),
		ExpiresAt:  time.Unix(0, wire.GetExpiresAtUnixNano()).UTC(),
		Replay:     wire.GetReplay(),
	}
	if grant.AdmittedAt.Before(scope.Basis.Serving.ObservedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > 2*time.Minute ||
		(!grant.Replay && (before == nil || before.Policy != (backingchange.RestartPolicy{Name: "no"}) ||
			grant.AdmittedAt.Before(before.Serving.ObservedAt))) {
		return zero, invalidBackingChangeDelivery()
	}
	return grant, nil
}

func EncodeManagedPostgresRestartReport(
	wireScope *agentpb.BackingChangeManagedPostgresRestartScope,
	report ManagedPostgresRestartReport,
) (
	*agentpb.BackingChangeManagedPostgresRestartReport, error,
) {
	scope, err := openManagedPostgresRestartScope(wireScope, managedPostgresRestartWireActor(wireScope.GetRequest()))
	if err != nil || report.Basis != scope.Basis || !scope.matchesReport(report) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangeManagedPostgresRestartReport{
		Scope:          proto.CloneOf(wireScope),
		ActionRevision: report.ActionRevision,
		Observed:       encodeManagedPostgresRestartObservation(report.Observed),
	}, nil
}

func OpenManagedPostgresRestartReport(
	wire *agentpb.BackingChangeManagedPostgresRestartReport,
	authenticated workexecution.Identity,
) (
	ManagedPostgresRestartScope, ManagedPostgresRestartReport, error,
) {
	var noScope ManagedPostgresRestartScope
	var noReport ManagedPostgresRestartReport
	if wire == nil || RejectUnknown(wire) != nil {
		return noScope, noReport, invalidBackingChangeDelivery()
	}
	scope, err := openManagedPostgresRestartScope(wire.GetScope(), authenticated)
	if err != nil {
		return noScope, noReport, err
	}
	observed, err := openManagedPostgresRestartObservation(wire.GetObserved())
	report := ManagedPostgresRestartReport{
		Basis:          scope.Basis,
		ActionRevision: wire.GetActionRevision(),
		Observed:       observed,
	}
	if err != nil || !scope.matchesReport(report) {
		return noScope, noReport, invalidBackingChangeDelivery()
	}
	return scope, report, nil
}

func EncodeManagedPostgresRestartAck(report *agentpb.BackingChangeManagedPostgresRestartReport, receiptRevision int64) (
	*agentpb.BackingChangeManagedPostgresRestartAck, error,
) {
	wire := &agentpb.BackingChangeManagedPostgresRestartAck{
		Accepted:        proto.CloneOf(report),
		ReceiptRevision: receiptRevision,
	}
	if _, err := OpenManagedPostgresRestartAck(wire, report); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRestartAck(wire *agentpb.BackingChangeManagedPostgresRestartAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRestartReport,
) (int64, error) {
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return 0, invalidBackingChangeDelivery()
	}
	_, report, err := OpenManagedPostgresRestartReport(
		expectedReport,
		managedPostgresRestartWireActor(expectedReport.GetScope().GetRequest()),
	)
	if err != nil || wire.GetReceiptRevision() <= report.ActionRevision {
		return 0, invalidBackingChangeDelivery()
	}
	return wire.GetReceiptRevision(), nil
}

func (scope ManagedPostgresRestartScope) matchesObservation(observed ManagedPostgresRestartObservation) bool {
	live, basis := observed.Serving, scope.Basis
	return validManagedPostgresRestartObservation(observed) && live.Candidate == basis.Serving.Candidate &&
		live.ServerVersion == basis.Serving.ServerVersion && live.PostmasterStartedAt.Equal(basis.Serving.PostmasterStartedAt) &&
		!live.ObservedAt.Before(basis.Serving.ObservedAt) && observed.EndpointEpoch == basis.EndpointEpoch &&
		observed.ConfigSHA256 == basis.ConfigSHA256 &&
		(observed.Policy == basis.Policy || observed.Policy == (backingchange.RestartPolicy{Name: "no"}))
}

func (scope ManagedPostgresRestartScope) matchesReport(report ManagedPostgresRestartReport) bool {
	return report.Basis == scope.Basis && report.ActionRevision > scope.Basis.ServingRevision &&
		report.Observed.Policy == scope.Basis.Policy && scope.matchesObservation(report.Observed)
}
