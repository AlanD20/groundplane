package publicingressauthority

import (
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

func TestRemoteRouteSelectsExactAcknowledgedPrivateOrigin(t *testing.T) {
	_, _, request, state := captureEdgeFixture(t)
	reviewed := request.Routes[0]
	route := environmentprojection.EnvironmentRouteProjection{
		EnvironmentID: reviewed.EnvironmentID,
		Desired:       reviewed.Source,
	}
	verified := state.Applied.Manifest.Routes[0]
	proxy := NetworkRoute{ReleaseID: verified.ReleaseID, ProxyDigest: verified.ProxyDigest,
		Addresses: map[string]netip.AddrPort{"zone-a": verified.Workload}}
	for _, variant := range []string{"stale release", "stale proxy config", "unreserved address", "another host",
		"different path", "withdrawn", "ambiguous exact match"} {
		t.Run(variant, func(t *testing.T) {
			other := verified
			other.Revision++
			switch variant {
			case "stale release":
				other.ReleaseID = ids.New(ids.KindDeployment)
			case "stale proxy config":
				other.ProxyDigest = strings.Repeat("a", 64)
			case "unreserved address":
				other.Workload = netip.MustParseAddrPort("10.91.0.11:8080")
			case "another host":
				other.Host = "other.example.test"
			case "different path":
				other.Path = "/other/*"
			case "withdrawn":
				other.Serving = false
			}
			if _, err := matchRemoteOrigin(route, proxy, ingressexecution.PrivateOriginManifest{
				Routes: []ingressexecution.PrivateOriginRoute{other},
			}); variant != "ambiguous exact match" && err == nil {
				t.Fatal("accepted an unmatched origin")
			}
			selected, err := matchRemoteOrigin(route, proxy, ingressexecution.PrivateOriginManifest{
				Routes: []ingressexecution.PrivateOriginRoute{other, verified},
			})
			if variant == "ambiguous exact match" {
				if err == nil {
					t.Fatal("two exact matches must block publication")
				}
			} else if err != nil || selected != verified {
				t.Fatal("a historical origin masked the exact acknowledged origin", err)
			}
		})
	}
}
