package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumManagedPostgresPredecessorObservationBytes = 32 * 1024

func EncodeManagedPostgresRestorePredecessorRequest(
	scope backingchange.ManagedPostgresPredecessorAbsence,
	volumeRoot string,
) (*agentpb.ObserveManagedPostgresRestorePredecessor, error) {
	raw, err := canonicalManagedPostgresPredecessorAbsence(scope, volumeRoot)
	if err != nil {
		return nil, err
	}
	return &agentpb.ObserveManagedPostgresRestorePredecessor{Scope: raw}, nil
}

func ValidateManagedPostgresRestorePredecessorRequest(query *agentpb.ObserveManagedPostgresRestorePredecessor) error {
	if query == nil || RejectUnknown(query) != nil || len(query.GetScope()) == 0 ||
		len(query.GetScope()) > MaximumManagedPostgresPredecessorAbsenceBytes {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func OpenManagedPostgresRestorePredecessorRequest(
	query *agentpb.ObserveManagedPostgresRestorePredecessor,
	hostID, volumeRoot string,
) (backingchange.ManagedPostgresPredecessorAbsence, error) {
	var zero, scope backingchange.ManagedPostgresPredecessorAbsence
	if ValidateManagedPostgresRestorePredecessorRequest(query) != nil ||
		json.Unmarshal(query.GetScope(), &scope) != nil ||
		scope.Topology.HostID != hostID {
		return zero, invalidBackingChangeDelivery()
	}
	raw, err := canonicalManagedPostgresPredecessorAbsence(scope, volumeRoot)
	if err != nil || !bytes.Equal(raw, query.GetScope()) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func EncodeManagedPostgresRestorePredecessorResult(
	requestID string,
	query *agentpb.ObserveManagedPostgresRestorePredecessor,
	present bool,
	absence *backingchange.ManagedPostgresAbsenceObservation,
) (*agentpb.ManagedPostgresRestorePredecessorResult, error) {
	result := &agentpb.ManagedPostgresRestorePredecessorResult{
		RequestSha256: managedPostgresRestorePredecessorRequestDigest(requestID, query),
	}
	switch {
	case present && absence != nil:
		return nil, invalidBackingChangeDelivery()
	case present:
		result.Outcome = &agentpb.ManagedPostgresRestorePredecessorResult_Present{Present: true}
	case absence != nil:
		raw, err := json.Marshal(absence)
		if err != nil {
			return nil, errs.Wrap(errs.KindInternal, err)
		}
		raw, err = jcs.Canonicalize(raw)
		if err != nil {
			return nil, invalidBackingChangeDelivery()
		}
		result.Outcome = &agentpb.ManagedPostgresRestorePredecessorResult_Absence{Absence: raw}
	default:
		result.Outcome = &agentpb.ManagedPostgresRestorePredecessorResult_Unavailable{Unavailable: true}
	}
	_, _, err := openManagedPostgresRestorePredecessorResult(requestID, query, result)
	return result, err
}

func ValidateManagedPostgresRestorePredecessorResult(
	requestID string,
	query *agentpb.ObserveManagedPostgresRestorePredecessor,
	result *agentpb.ManagedPostgresRestorePredecessorResult,
) error {
	_, _, err := openManagedPostgresRestorePredecessorResult(requestID, query, result)
	return err
}

func OpenManagedPostgresRestorePredecessorResult(
	requestID string,
	query *agentpb.ObserveManagedPostgresRestorePredecessor,
	result *agentpb.ManagedPostgresRestorePredecessorResult,
) (bool, *backingchange.ManagedPostgresAbsenceObservation, error) {
	present, absence, err := openManagedPostgresRestorePredecessorResult(requestID, query, result)
	if err == nil && result.GetUnavailable() {
		err = errs.New(errs.KindStateConflict, "Managed PostgreSQL predecessor observation is unavailable")
	}
	return present, absence, err
}

func openManagedPostgresRestorePredecessorResult(
	requestID string,
	query *agentpb.ObserveManagedPostgresRestorePredecessor,
	result *agentpb.ManagedPostgresRestorePredecessorResult,
) (bool, *backingchange.ManagedPostgresAbsenceObservation, error) {
	if ids.Validate(ids.KindOperation, "op_"+requestID) != nil ||
		ValidateManagedPostgresRestorePredecessorRequest(query) != nil ||
		result == nil ||
		RejectUnknown(result) != nil ||
		!bytes.Equal(result.GetRequestSha256(),
			managedPostgresRestorePredecessorRequestDigest(requestID, query)) {
		return false, nil, invalidBackingChangeDelivery()
	}
	switch outcome := result.GetOutcome().(type) {
	case *agentpb.ManagedPostgresRestorePredecessorResult_Present:
		if outcome.Present {
			return true, nil, nil
		}
	case *agentpb.ManagedPostgresRestorePredecessorResult_Unavailable:
		if outcome.Unavailable {
			return false, nil, nil
		}
	case *agentpb.ManagedPostgresRestorePredecessorResult_Absence:
		var observed backingchange.ManagedPostgresAbsenceObservation
		var scope backingchange.ManagedPostgresPredecessorAbsence
		if len(outcome.Absence) == 0 || len(outcome.Absence) > maximumManagedPostgresPredecessorObservationBytes ||
			json.Unmarshal(outcome.Absence, &observed) != nil || json.Unmarshal(query.GetScope(), &scope) != nil ||
			observed.Validate(scope) != nil {
			break
		}
		raw, err := json.Marshal(observed)
		if err != nil {
			break
		}
		canonical, err := jcs.Canonicalize(raw)
		if err == nil && bytes.Equal(canonical, outcome.Absence) {
			return false, &observed, nil
		}
	}
	return false, nil, invalidBackingChangeDelivery()
}

func managedPostgresRestorePredecessorRequestDigest(
	requestID string,
	query *agentpb.ObserveManagedPostgresRestorePredecessor,
) []byte {
	digest := sha256.New()
	digest.Write([]byte("groundplane-managed-postgres-restore-predecessor-v1\n" + requestID + "\n"))
	digest.Write(query.GetScope())
	return digest.Sum(nil)
}
