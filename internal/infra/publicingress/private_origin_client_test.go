package publicingress

import (
	"bytes"
	"encoding/json"
	"net/netip"
	"strings"
	"testing"
)

func TestPrivateOriginProbeRejectsOtherPublicationEvidence(t *testing.T) {
	route := PrivateOriginRoute{Revision: 3, Host: "app.example.test", Path: "/app/*", ReleaseID: "release-example",
		ProxyDigest: strings.Repeat("a", 64), Workload: netip.MustParseAddrPort("10.32.0.11:8080")}
	nonce := strings.Repeat("e", 64)
	exact := PrivateOriginProof{Nonce: nonce, Revision: route.Revision, Host: route.Host, Path: route.Path,
		ReleaseID: route.ReleaseID, ProxyDigest: route.ProxyDigest, Workload: route.Workload}
	read := func(proof PrivateOriginProof) (PrivateOriginProof, error) {
		t.Helper()
		raw, err := json.Marshal(proof)
		if err != nil {
			t.Fatal(err)
		}
		return readPrivateOriginProof(bytes.NewReader(raw), route, nonce)
	}
	if got, err := read(exact); err != nil || got != exact {
		t.Fatalf("captured origin proof differs: %v, %v", got, err)
	}
	for name, mutate := range map[string]func(*PrivateOriginProof){
		"earlier challenge": func(proof *PrivateOriginProof) { proof.Nonce = strings.Repeat("c", 64) },
		"earlier revision":  func(proof *PrivateOriginProof) { proof.Revision-- },
		"other host":        func(proof *PrivateOriginProof) { proof.Host = "other.example.test" },
		"other path":        func(proof *PrivateOriginProof) { proof.Path = "/unrelated/*" },
		"other release":     func(proof *PrivateOriginProof) { proof.ReleaseID = "different-release" },
		"other proxy":       func(proof *PrivateOriginProof) { proof.ProxyDigest = strings.Repeat("b", 64) },
		"other socket": func(proof *PrivateOriginProof) {
			proof.Workload = netip.MustParseAddrPort("10.32.0.12:8080")
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := exact
			mutate(&changed)
			if _, err := read(changed); err == nil {
				t.Fatal("accepted proof of another publication")
			}
		})
	}
}
