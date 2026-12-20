package composehelper

import "testing"

func TestPostgresReplicationSourceSQLRecoveryKeepsRolePresenceDistinctFromProvenance(t *testing.T) {
	const load = "2026-12-07T10:00:00.123456Z|"
	for _, test := range []struct {
		name   string
		row    string
		oid    uint32
		marked bool
		busy   bool
		valid  bool
	}{
		{name: "positively absent", row: load + "0|t|f|t|f|f|f|f|f|f|f\n", valid: true},
		{name: "unmarked role with expected attributes", row: load + "10000|t|f|t|f|f|t|f|f|f|f\n", oid: 10000, valid: true},
		{name: "marked role still in use", row: load + "10000|t|f|t|f|t|t|t|t|t|t\n", oid: 10000, marked: true, busy: true, valid: true},
		{name: "absent role cannot be marked", row: load + "0|t|f|t|f|t|f|f|f|f|f\n"},
		{name: "no probe result before cutoff or with in-flight backend"},
		{name: "missing role or cutoff facts", row: load + "0|t|f|t|f\n"},
		{name: "contradictory loaded settings", row: load + "0|t|t|t|f|f|f|f|f|f|f\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := parsePostgresReplicationSourceSQLRecovery([]byte(test.row))
			if (err == nil) != test.valid || result.RoleOID != test.oid || result.RoleMarked != test.marked ||
				result.RoleSessions != test.busy || result.RoleMemberships != test.busy || result.RoleDepends != test.busy ||
				result.RoleSettings != test.busy {
				t.Fatalf("unexpected source SQL recovery proof: %+v, %v", result, err)
			}
		})
	}
}
