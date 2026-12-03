package operatorhostpolicy

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestAutoRequiresAnExactOperatorRule(t *testing.T) {
	host, otherHost := ids.New(ids.KindHost), ids.New(ids.KindHost)
	executable := "/usr/bin/df"
	script := "printf '%s\\n' 'ready'\n"
	entries := []Entry{
		{HostID: host, Command: Command{Executable: executable, Args: []string{"-h", "/"}}},
		{HostID: host, Command: Command{Script: script}},
		{HostID: host, Command: Command{Executable: "/usr/bin/stat", Args: []string{"*.txt"}}},
	}
	policy, err := New(Auto, entries)
	if err != nil {
		t.Fatal(err)
	}
	entries[0].Command.Args[0] = "-P"
	entries[1].Command.Script = "true"
	for _, test := range []struct {
		name   string
		hostID string
		cmd    Command
		want   Decision
	}{
		{"original rule remains exact", host, Command{Executable: executable, Args: []string{"-h", "/"}}, Automatic},
		{"target host differs", otherHost, Command{Executable: executable, Args: []string{"-h", "/"}}, Review},
		{"executable differs", host, Command{Executable: "/usr/local/bin/df", Args: []string{"-h", "/"}}, Review},
		{"arguments reordered", host, Command{Executable: executable, Args: []string{"/", "-h"}}, Review},
		{"argument prefix", host, Command{Executable: executable, Args: []string{"-h"}}, Review},
		{"argument appended", host, Command{Executable: executable, Args: []string{"-h", "/", ""}}, Review},
		{"mutated source rule", host, entries[0].Command, Review},
		{"exact script", host, Command{Script: script}, Automatic},
		{"script adds a newline", host, Command{Script: script + "\n"}, Review},
		{"script trims a newline", host, Command{Script: strings.TrimSuffix(script, "\n")}, Review},
		{"literal asterisk", host, Command{Executable: "/usr/bin/stat", Args: []string{"*.txt"}}, Automatic},
		{"asterisk does not expand", host, Command{Executable: "/usr/bin/stat", Args: []string{"file.txt"}}, Review},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := policy.Decide(Entry{HostID: test.hostID, Command: test.cmd}, RestrictedShell)
			if err != nil || got != test.want {
				t.Fatalf("Decide = %v, %v, want %v", got, err, test.want)
			}
		})
	}
}

func TestReviewModesNeverWaiveSeparatePrivilegedOrSecretApproval(t *testing.T) {
	target := Entry{HostID: ids.New(ids.KindHost), Command: Command{Executable: "/usr/bin/df"}}
	for _, mode := range []Mode{"", Ask, Auto, NoApproval} {
		var entries []Entry
		if mode == Auto {
			entries = []Entry{target}
		}
		policy, err := New(mode, entries)
		if err != nil {
			t.Fatal(err)
		}
		for _, class := range []ExecutionClass{RestrictedShell, Privileged, SecretBearing} {
			want := Review
			if class == RestrictedShell && (mode == Auto || mode == NoApproval) {
				want = Automatic
			}
			if got, err := policy.Decide(target, class); err != nil || got != want {
				t.Fatalf("mode %q, class %q: Decide = %v, %v, want %v", mode, class, got, err, want)
			}
		}
	}
}

func TestInvalidPoliciesAndRequestsFailClosed(t *testing.T) {
	host := ids.New(ids.KindHost)
	valid := Entry{HostID: host, Command: Command{Executable: "/usr/bin/df"}}
	for _, test := range []struct {
		mode    Mode
		entries []Entry
	}{
		{Mode("unknown"), nil},
		{NoApproval, []Entry{valid}},
		{Auto, make([]Entry, MaximumEntries+1)},
		{Auto, []Entry{valid, {HostID: "host-*", Command: valid.Command}}},
	} {
		policy, err := New(test.mode, test.entries)
		if err == nil {
			t.Fatalf("accepted invalid %q policy", test.mode)
		}
		if decision, _ := policy.Decide(valid, RestrictedShell); decision != Review {
			t.Fatal("invalid configuration retained an automatic permission")
		}
	}
	noApproval, err := New(NoApproval, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []Entry{
		{},
		{HostID: "controller", Command: valid.Command},
		{HostID: host, Command: Command{Executable: "df"}},
		{HostID: host, Command: Command{Executable: "/usr/bin/../bin/df"}},
		{HostID: host, Command: Command{Executable: valid.Command.Executable, Script: "true"}},
		{HostID: host, Command: Command{Script: "\x00"}},
		{HostID: host, Command: Command{Script: strings.Repeat("x", MaximumCommandBytes+1)}},
		{HostID: host, Command: Command{Executable: "/usr/bin/df", Args: make([]string, MaximumArguments+1)}},
		{HostID: host, Command: Command{Executable: "/usr/bin/df", Args: []string{strings.Repeat("x", MaximumCommandBytes)}}},
	} {
		if decision, err := noApproval.Decide(target, RestrictedShell); err == nil || decision != Review {
			t.Fatal("granted automatic approval for an invalid target")
		}
	}
	if decision, err := noApproval.Decide(valid, ""); err == nil || decision != Review {
		t.Fatal("granted automatic approval without a verified execution class")
	}
}
