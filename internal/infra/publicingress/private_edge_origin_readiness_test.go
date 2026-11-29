package publicingress

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
)

func TestPrivateEdgeReadinessRejectsRequestsOutsideClosedPeerProbe(t *testing.T) {
	egress := netip.MustParseAddr("10.2.1.7")
	probe := privateEdgeOriginReadiness{
		Address: egress, DNSName: "origin.example.test", SPKI: [32]byte{1}, Nonce: [32]byte{2},
	}
	body, err := probe.encode()
	if err != nil {
		t.Fatal(err)
	}
	journal := &privateEdgeJournal{egress: egress}
	for _, scenario := range []struct {
		name   string
		method string
		path   string
		body   []byte
		status int
	}{
		{"same egress", http.MethodPost, privateEdgeOriginReadinessPath, body, http.StatusBadRequest},
		{"oversized", http.MethodPost, privateEdgeOriginReadinessPath, bytes.Repeat([]byte(" "), 1025), http.StatusBadRequest},
		{"get", http.MethodGet, privateEdgeOriginReadinessPath, body, http.StatusNotFound},
		{"target query", http.MethodPost, privateEdgeOriginReadinessPath + "?address=127.0.0.1", body, http.StatusNotFound},
		{"escaped path", http.MethodPost, "/%6frigin-readiness", body, http.StatusNotFound},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			request := httptest.NewRequest(scenario.method, scenario.path, bytes.NewReader(scenario.body))
			response := httptest.NewRecorder()
			journal.observeOriginReadiness(response, request)
			if response.Code != scenario.status || bytes.Equal(response.Body.Bytes(), probe.Nonce[:]) {
				t.Fatalf(
					"closed probe returned status %d, wanted %d with no readiness proof",
					response.Code,
					scenario.status,
				)
			}
		})
	}
}
