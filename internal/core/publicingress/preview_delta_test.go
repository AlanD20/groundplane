package publicingress

import (
	"net/netip"
	"testing"

	"github.com/AlanD20/groundplane/internal/core"
)

func TestPreviewHostnameDeltaPreservesForeignRoutingAndTLS(t *testing.T) {
	const preview = "pr-5.preview.example.test"
	baseline := Route{Source: core.Route{Host: "existing.example.test", Path: "/"},
		Endpoint: Endpoint{Address: netip.MustParseAddrPort("10.30.0.1:8080")}}
	approved := Route{Source: core.Route{Host: preview, Path: "/"},
		Endpoint: Endpoint{Address: netip.MustParseAddrPort("10.40.0.1:8080")}}
	configuration := func(routes ...Route) []byte {
		t.Helper()
		raw, err := render(routes)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	before, after := configuration(baseline), configuration(baseline, approved)
	if err := ValidatePreviewHostnameDelta(before, after, preview, true); err != nil ||
		!HasExactPreviewHostname(after, preview) {
		t.Fatalf("one hostname was not accepted: %v", err)
	}
	if err := ValidatePreviewHostnameDelta(after, before, preview, false); err != nil {
		t.Fatalf("exact hostname removal was not accepted: %v", err)
	}
	changed := baseline
	changed.Endpoint.Address = netip.MustParseAddrPort("10.30.0.4:8080")
	if err := ValidatePreviewHostnameDelta(before, configuration(changed, approved), preview, true); err == nil {
		t.Fatal("preview publication accepted a changed foreign upstream")
	}
	additionalPath := approved
	additionalPath.Source.Path = "/private"
	if err := ValidatePreviewHostnameDelta(
		before,
		configuration(baseline, approved, additionalPath),
		preview,
		true,
	); err == nil {
		t.Fatal("preview publication accepted an additional path on the approved hostname")
	}
}
