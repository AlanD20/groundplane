package composehelper

import (
	"testing"
	"time"
)

func TestPlanPostgresReplicationWALPolicy(t *testing.T) {
	_, intent, _ := postgresReplicationSlotFixture()
	prior := []byte("# a retained configuration line\nlog_checkpoints = off\n")
	const expected = "# a retained configuration line\nlog_checkpoints = off\n\n" +
		"# Groundplane replication WAL reservation\nmax_slot_wal_keep_size = 512\n"
	tests := []struct {
		name, setting, source                string
		slots, configured, changed, hasError bool
		wantProposed, wantCurrent            int64
		refuse                               bool
	}{
		{
			name:        "reuse existing bound without proposing a write",
			setting:     "256",
			source:      "configuration file",
			slots:       true,
			configured:  true,
			wantCurrent: 256 << 20,
		},
		{
			name:         "propose exact patch for unclaimed default",
			setting:      "-1",
			source:       "default",
			wantProposed: 512 << 20,
			wantCurrent:  -1,
		},
		{name: "preserve administrator unlimited override", setting: "-1", source: "command line", refuse: true},
		{name: "preserve policy waiting in file", setting: "-1", source: "default", configured: true, refuse: true},
		{name: "never lower WAL available to prior slots", setting: "-1", source: "default", slots: true, refuse: true},
		{
			name:       "preserve explicit larger limit",
			setting:    "1024",
			source:     "configuration file",
			configured: true,
			refuse:     true,
		},
		{name: "preserve zero retention", setting: "0", source: "configuration file", configured: true, refuse: true},
		{name: "invalid config is ineligible", setting: "-1", source: "default", hasError: true, refuse: true},
		{name: "pending restart is ineligible", setting: "-1", source: "default", changed: true, refuse: true},
		{name: "malformed setting is ineligible", setting: "--1", source: "default", refuse: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := postgresReplicationWALPolicyState{
				Setting:         test.setting,
				Source:          test.source,
				ConfigLoadedAt:  time.Now().UTC(),
				HasConfigErrors: test.hasError,
				HasFilePolicy:   test.configured,
				HasSlots:        test.slots,
				PendingRestart:  test.changed,
			}
			policy, err := planPostgresReplicationWALPolicy(intent, state)
			if err == nil && policy.ProposedLimit > 0 {
				err = sealPostgresReplicationWALConfig(&policy, prior)
			}
			if test.refuse {
				if err == nil || policy != (PostgresReplicationWALPolicyPreflight{}) {
					t.Fatalf("unsafe policy returned evidence: %+v, %v", policy, err)
				}
				return
			}
			if err != nil || policy.CurrentLimit != test.wantCurrent || policy.ProposedLimit != test.wantProposed ||
				policy.Intent != intent || policy.ConfigLoadedAt != state.ConfigLoadedAt {
				t.Fatalf("unexpected policy: %+v, %v", policy, err)
			}
			if test.wantProposed == 0 && (policy.PriorAutoSHA256 != "" || policy.NextAutoSHA256 != "") {
				t.Fatal("existing limit authorized an auto.conf replacement")
			}
			if test.wantProposed != 0 && (policy.PriorAutoSHA256 != postgresReplicationFileSHA(prior) ||
				policy.NextAutoSHA256 != postgresReplicationFileSHA([]byte(expected))) {
				t.Fatal("proposal did not preserve the exact predecessor and replacement bytes")
			}
		})
	}
}
