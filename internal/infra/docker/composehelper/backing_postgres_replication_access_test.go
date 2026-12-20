package composehelper

import (
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestPostgresNativeReplicationAccessRequiresOrderedCertificateOnlyRules(t *testing.T) {
	now := time.Now().UTC()
	role := "gp_r_" + strings.Repeat("a", 48)
	input := PostgresReplicationProtectedAccess{SourceAddress: netip.MustParseAddr("10.55.0.2"),
		StandbyAddress: netip.MustParseAddr("10.55.0.3"), InstalledAt: now.Add(-time.Second)}
	tests := []struct {
		name   string
		change func(*postgresProtectedSourceRules)
	}{
		{name: "exact source role and file"},
		{name: "weak role", change: func(r *postgresProtectedSourceRules) { r.RoleReady = false }},
		{name: "TLS misconfigured", change: func(r *postgresProtectedSourceRules) { r.TLSReady = false }},
		{name: "another HBA parse error", change: func(r *postgresProtectedSourceRules) { r.HBAParseOK = false }},
		{
			name:   "configuration not reloaded",
			change: func(r *postgresProtectedSourceRules) { r.LoadedAt = input.InstalledAt.Add(-time.Second) },
		},
		{name: "subnet access", change: func(r *postgresProtectedSourceRules) { r.Rules[0].Mask = "255.255.255.0" }},
		{
			name:   "unapproved standby",
			change: func(r *postgresProtectedSourceRules) { r.Rules[0].Address = "10.55.0.9" },
		},
		{
			name:   "certificate name remapped",
			change: func(r *postgresProtectedSourceRules) { r.Rules[0].Options = append(r.Rules[0].Options, "map=other") },
		},
		{name: "cleartext access", change: func(r *postgresProtectedSourceRules) { r.Rules[0].Type = "host" }},
		{name: "ordinary SQL accepted", change: func(r *postgresProtectedSourceRules) { r.Rules[2].Auth = "trust" }},
		{
			name:   "replication local rule omitted",
			change: func(r *postgresProtectedSourceRules) { r.Rules = r.Rules[:4] },
		},
		{
			name:   "generic access takes precedence",
			change: func(r *postgresProtectedSourceRules) { r.Rules[0], r.Rules[2] = r.Rules[2], r.Rules[0] },
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			observed := postgresProtectedSourceRules{RoleReady: true, TLSReady: true, HBAParseOK: true,
				LoadedAt: now.Add(-time.Millisecond), Rules: []postgresProtectedSourceRule{
					{
						Number:   1,
						Type:     "hostssl",
						Database: []string{"replication"},
						Address:  "10.55.0.3",
						Mask:     "255.255.255.255",
						Auth:     "cert",
						Options:  []string{"clientcert=verify-full"},
					},
					{Number: 2, Type: "host", Database: []string{"replication"}, Address: "all", Auth: "reject"},
					{Number: 3, Type: "host", Database: []string{"all"}, Address: "all", Auth: "reject"},
					{Number: 4, Type: "local", Database: []string{"replication"}, Auth: "reject"},
					{Number: 5, Type: "local", Database: []string{"all"}, Auth: "reject"},
				}}
			for index := range observed.Rules {
				observed.Rules[index].Users = []string{role}
			}
			if test.change != nil {
				test.change(&observed)
			}
			if result := matchesPostgresProtectedSourceRules(observed, input, role, now); result != (test.change == nil) {
				t.Fatalf("unexpected protected replication authority: %t", result)
			}
		})
	}
}
