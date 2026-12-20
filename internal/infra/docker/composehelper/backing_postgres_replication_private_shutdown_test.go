package composehelper

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestPostgresNativeReplicationShutdownControlRequiresCleanPrimaryCheckpoint(t *testing.T) {
	const clean = "Database system identifier:            7365051871061234567\n" +
		"Database cluster state:               shut down\n" +
		"Latest checkpoint location:           1/ABC0\n" +
		"Latest checkpoint's TimeLineID:       2\n"
	want := postgres16protocol.ReplicationIdentity{SystemID: "7365051871061234567", Timeline: 2, FlushLSN: "1/ABC0"}
	got, err := parsePrivatePostgresShutdownControl(clean)
	if err != nil || got != want {
		t.Fatalf("expected the exact stopped primary checkpoint, got %+v: %v", got, err)
	}
	for _, tt := range []struct{ name, control string }{
		{"standby shutdown", strings.Replace(clean, "shut down", "shut down in recovery", 1)},
		{"unclean exit", strings.Replace(clean, "shut down", "in production", 1)},
		{"duplicate state", clean + "Database cluster state: shut down\n"},
		{"missing timeline", strings.Replace(clean, "TimeLineID", "PrevTimeLineID", 1)},
		{"invalid checkpoint", strings.Replace(clean, "1/ABC0", "0/0", 1)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := parsePrivatePostgresShutdownControl(tt.control); err == nil {
				t.Fatalf("unexpected checkpoint: %+v", got)
			}
		})
	}
}
