package mysql84execution

import (
	"strings"
	"testing"
)

func TestMySQLServingConsumerRequiresExactGrants(t *testing.T) {
	input := ServingConsumerProbe{Account: "gp_owner", Databases: []string{"gp_owner", "gp_other"}}
	to := " TO `gp_owner`@`%`"
	usage := "GRANT USAGE ON *.*" + to
	own := "GRANT ALL PRIVILEGES ON `gp\\_owner`.*" + to
	other := "GRANT ALL PRIVILEGES ON `gp\\_other`.*" + to
	for _, tt := range []struct {
		name        string
		grants      []string
		partialMode bool
		want        bool
	}{
		{name: "both exact grants", grants: []string{usage, own, other}, want: true},
		{name: "literal underscore under partial revokes", grants: []string{usage,
			strings.ReplaceAll(own, "\\", ""), strings.ReplaceAll(other, "\\", "")}, partialMode: true, want: true},
		{name: "wildcard grant", grants: []string{usage, own, strings.ReplaceAll(other, "\\", "")}},
		{name: "extra account privilege", grants: []string{usage, own, other, "GRANT RELOAD ON *.*" + to}},
		{name: "missing full privileges", grants: []string{usage, own, strings.ReplaceAll(other, "ALL PRIVILEGES", "SELECT")}},
		{name: "grant option", grants: []string{usage, own, other + " WITH GRANT OPTION"}},
		{name: "duplicated owner grant", grants: []string{usage, own, own}},
		{name: "substituted database grant", grants: []string{usage, own, strings.ReplaceAll(other, "other", "foreign")}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := matchesServingConsumerGrants(input, tt.grants, tt.partialMode); got != tt.want {
				t.Fatalf("grant verification = %t, want %t", got, tt.want)
			}
		})
	}
}
