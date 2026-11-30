package gitdeliveryoperator

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/infra/etcd/runners"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
)

func TestGitRunnerSelectorsReportProviderReadinessForPools(t *testing.T) {
	t.Parallel()

	registered := func(id int64, status string, busy bool, labels ...string) registeredRunner {
		return registeredRunner{
			provider: githubapp.Runner{
				ID: id, Status: status, Busy: busy, Labels: labels,
				GroupID: 20, GroupName: "Build runners",
			},
			local: runners.RunnerDesiredRecord{Labels: labels},
		}
	}
	selectors := gitRunnerSelectors([]registeredRunner{
		registered(1, "online", false, "self-hosted", "shared"),
		registered(2, "online", true, "self-hosted", "shared"),
		registered(3, "offline", false, "self-hosted", "shared"),
		registered(4, "online", true, "self-hosted", "busy-only"),
		registered(5, "offline", false, "self-hosted", "offline-only"),
	})

	type counts struct {
		matching  int
		online    int
		available int
	}
	got := make(map[string]counts, len(selectors))
	for _, selector := range selectors {
		key := selector.Label + "/" + selector.Group
		got[key] = counts{selector.Matching, selector.Online, selector.Available}
	}
	want := map[string]counts{
		"busy-only/":              {matching: 1, online: 1},
		"busy-only/Build runners": {matching: 1, online: 1},
		"offline-only/":           {matching: 1},
		"offline-only/Build runners": {
			matching: 1,
		},
		"self-hosted/":              {matching: 5, online: 3, available: 1},
		"self-hosted/Build runners": {matching: 5, online: 3, available: 1},
		"shared/":                   {matching: 3, online: 2, available: 1},
		"shared/Build runners":      {matching: 3, online: 2, available: 1},
	}
	if len(got) != len(want) {
		t.Fatalf("selector count = %d, want %d: %#v", len(got), len(want), got)
	}
	for key, expected := range want {
		if actual, ok := got[key]; !ok || actual != expected {
			t.Errorf("selector %q = %#v, want %#v", key, actual, expected)
		}
	}
}

func TestGitRunnerSelectorsExcludeLabelsMissingFromProvider(t *testing.T) {
	t.Parallel()

	selectors := gitRunnerSelectors([]registeredRunner{{
		provider: githubapp.Runner{Status: "online", Labels: []string{"self-hosted"}},
		local: runners.RunnerDesiredRecord{
			Labels: []string{"self-hosted", "local-only"},
		},
	}})
	if len(selectors) != 1 || selectors[0].Label != "self-hosted" {
		t.Fatalf("selectors = %#v, want only the provider-visible label", selectors)
	}
}
