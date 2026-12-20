package agent

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestActiveProtectedSourceReloadAdvancesToExactRetryOrRoleRetirement(t *testing.T) {
	observation := backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation{
		GrantRevision: 40,
		Observation:   backingchange.PostgresReplicationSourceSQLRecoveryObservation{InstallRevision: 22},
	}
	evidence := workexecution.Input{ID: "reload-proof"}
	before := &executionplan.PostgresReplicationProtectedSourceSQLRecovery{
		Reload: &executionplan.PostgresReplicationProtectedSourceReload{
			Recovery: &executionplan.PostgresReplicationProtectedSourceReloadRecovery{
				Observation: &observation, ObservationRevision: 41, ObservationEvidence: evidence,
			},
		},
	}
	nextGrant := backingchange.PostgresReplicationProtectedSourceReloadGrant{
		Revision: 42, RetryPredecessorRevision: 40, Observation: observation.Observation,
		ObservationRevision: 41, ObservationEvidence: evidence,
	}
	next := &executionplan.PostgresReplicationProtectedSourceReload{
		Recovery: &executionplan.PostgresReplicationProtectedSourceReloadRecovery{PriorGrant: nextGrant},
	}
	next.Recovery.PriorGrant.ObservationRevision++
	if advanceActivePostgresProtectedSourceReloadRecovery(before, next) {
		t.Fatal("an unrelated retry was accepted as the active reload successor")
	}
	next.Recovery.PriorGrant = nextGrant
	old := before.Reload
	if !advanceActivePostgresProtectedSourceReloadRecovery(before, next) || before.Reload != next {
		t.Fatal("the expired retry did not advance to its exact authenticated successor")
	}
	before.Reload = old
	next.Recovery = nil
	next.RoleRetirement = &executionplan.PostgresReplicationProtectedSourceRoleRetirement{ReloadGrant: nextGrant}
	if !advanceActivePostgresProtectedSourceReloadRecovery(before, next) || before.Reload != next {
		t.Fatal("the verified retry did not advance to its exact role-retirement phase")
	}
}
