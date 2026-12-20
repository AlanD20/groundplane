package executionplan

import (
	"bytes"
	"testing"

	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestPostgresRollbackInspectionKeepsPrivateMaterialScopedAndCleared(t *testing.T) {
	attempt, _, _, _ := postgresRollbackWireFixture(t)
	if _, err := EncodePostgresRollbackInspectionRequest(attempt, 0, true); err == nil {
		t.Fatal("original runtime could be requested before candidate fencing")
	}
	preflight, err := EncodePostgresRollbackInspectionRequest(attempt, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	original, err := EncodePostgresRollbackInspectionRequest(attempt, 42, true)
	if err != nil {
		t.Fatal(err)
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, err := DecodePostgresRollbackInspectionRequest(original, foreign); err == nil {
		t.Fatal("private runtime request was accepted from a different Agent generation")
	}
	candidateBytes, priorBytes := []byte("candidate material"), []byte("prior identity")
	delivery := &agentpb.BackingChangePostgresRollbackInspectionDelivery{Accepted: preflight,
		CandidateRuntime: candidateBytes, PriorRuntime: priorBytes}
	if err := ValidatePostgresRollbackInspectionDelivery(delivery, preflight); err != nil {
		t.Fatal(err)
	}
	if err := ValidatePostgresRollbackInspectionDelivery(delivery, original); err == nil {
		t.Fatal("preflight materials matched a request for the fenced original")
	}
	ClearPostgresRollbackInspectionDelivery(delivery)
	if !bytes.Equal(candidateBytes, make([]byte, len(candidateBytes))) ||
		!bytes.Equal(priorBytes, make([]byte, len(priorBytes))) {
		t.Fatal("preflight material remained in memory after release")
	}
	delivery.Accepted, delivery.OriginalArtifact = original, []byte("original material")
	if err := ValidatePostgresRollbackInspectionDelivery(delivery, original); err != nil {
		t.Fatal(err)
	}
	delivery.CandidateRuntime = []byte("unexpected combined delivery")
	if err := ValidatePostgresRollbackInspectionDelivery(delivery, original); err == nil {
		t.Fatal("combined private payload escaped the separate delivery contract")
	}
	ClearPostgresRollbackInspectionDelivery(delivery)
}
