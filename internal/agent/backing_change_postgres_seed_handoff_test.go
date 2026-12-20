package agent

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

func TestActivePostgresSeedRecoveryWaitsForVerifiedRemovalBeforeSlotHandoff(t *testing.T) {
	const launchRevision, custodyRevision, removedRevision = 11, 12, 14
	seed := executionplan.PostgresReplicationSeedRecovery{LaunchRevision: launchRevision}
	previous := executionplan.PostgresReplicationBridgeRetirementScope{SeedRecovery: &seed}
	if advanceActivePostgresSeedRecovery(&previous, executionplan.PostgresReplicationBridgeRetirementScope{
		SeedHelperRetiredRevision: removedRevision,
	}) {
		t.Fatal("an in-flight observation skipped the admitted helper removal phase")
	}
	seed.RemovalCustodyRevision = custodyRevision
	if advanceActivePostgresSeedRecovery(&previous, executionplan.PostgresReplicationBridgeRetirementScope{
		SeedHelperRetiredRevision: custodyRevision,
	}) {
		t.Fatal("the in-flight removal's own custody revision authorized slot recovery")
	}
	if advanceActivePostgresSeedRecovery(&previous, executionplan.PostgresReplicationBridgeRetirementScope{
		SeedHelperRetiredRevision: removedRevision, SeedStageSlotAbsenceRevision: removedRevision + 1,
	}) {
		t.Fatal("removal skipped slot observation")
	}
	if !advanceActivePostgresSeedRecovery(&previous, executionplan.PostgresReplicationBridgeRetirementScope{
		SeedHelperRetiredRevision: removedRevision,
	}) || previous.SeedRecovery != nil || previous.SeedHelperRetiredRevision != removedRevision {
		t.Fatal("the verified removal did not advance to the existing slot observation phase")
	}
}
