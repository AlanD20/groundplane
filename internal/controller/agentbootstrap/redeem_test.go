package agentbootstrap

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// A malformed request must not spend a registration token. The dedicated
// listener must never expose administrative routes or leak callback failures.
func TestRegistrationRedeemLimitsAuthority(t *testing.T) {
	hostID := ids.New(ids.KindHost)
	secret := strings.Repeat("A", 43)
	body := `{"host_id":"` + hostID + `","csr":"csr"}`
	handler := redeemHandler(
		config.RemoteAgentBootstrapConfig{},
		"",
		func(ctx context.Context, host, token, csr string) (Response, error) {
			if ctx.Err() != nil || host != hostID || token != secret || csr != "csr" {
				t.Fatal("registration callback received unexpected authority")
			}
			return Response{}, errs.New(errs.KindStateConflict, "private redemption detail")
		},
	)
	for _, test := range []struct {
		name, path, body, bearer string
		status                   int
	}{
		{"admin path", "/api/v1/remote-hosts", body, secret, http.StatusNotFound},
		{"query", redeemPath + "?source=otherwise-valid", body, secret, http.StatusNotFound},
		{"escaped path", "/api/v1/agent-bootstrap/red%65em", body, secret, http.StatusNotFound},
		{"missing secret", redeemPath, body, "", http.StatusUnauthorized},
		{"duplicate members", redeemPath, `{"host_id":"` + hostID + `","csr":"csr","csr":"csr"}`, secret, http.StatusBadRequest},
		{"unknown member", redeemPath, `{"host_id":"` + hostID + `","csr":"csr","extra":true}`, secret, http.StatusBadRequest},
		{"large body", redeemPath, strings.Repeat(" ", maximumRedeemBody+1), secret, http.StatusRequestEntityTooLarge},
		{"secret rejected", redeemPath, body, secret, http.StatusUnauthorized},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, test.path, strings.NewReader(test.body))
			request.Header.Set("Content-Type", "application/json")
			if test.bearer != "" {
				request.Header.Set("Authorization", "Bearer "+test.bearer)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != test.status || response.Header().Get("Cache-Control") != "no-store" ||
				response.Body.Len() != 0 {
				t.Fatalf(
					"bootstrap response status = %d, header = %v, body = %q",
					response.Code,
					response.Header(),
					response.Body,
				)
			}
		})
	}
}

// The accepted CSR returns only public certificate bytes and policy from the
// startup listener, including when a provider tries to supply its own endpoint.
func TestRegistrationReturnsOpaqueIdentityAndPinnedRuntimePolicy(t *testing.T) {
	hostID, agentID := ids.New(ids.KindHost), ids.New(ids.KindAgent)
	leaf, authority := testCertificate(t, false), testCertificate(t, true)
	cfg := config.RemoteAgentBootstrapConfig{
		ControllerEndpoint: "controller.example:443", ControllerServerName: "controller.example",
		AgentImage: "registry.example/agent@sha256:" + strings.Repeat("a", 64),
	}
	responseValue := Response{
		HostID: hostID, AgentID: agentID, Generation: 1, Certificate: leaf, EnrollmentCACertificate: authority,
		VolumeRoot: environmentpath.DefaultVolumeRoot, ControllerEndpoint: "another.example:443",
	}
	handler := redeemHandler(cfg, authority, func(context.Context, string, string, string) (Response, error) {
		return responseValue, nil
	})
	redeem := func() *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(
			http.MethodPost,
			redeemPath,
			strings.NewReader(`{"host_id":"`+hostID+`","csr":"csr"}`),
		)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer "+strings.Repeat("A", 43))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	response := redeem()
	var actual Response
	if err := json.Unmarshal(response.Body.Bytes(), &actual); err != nil || response.Code != http.StatusOK {
		t.Fatalf("registration response status = %d, error = %v", response.Code, err)
	}
	if actual.Certificate != leaf || actual.HostID != hostID || actual.AgentID != agentID || actual.Generation != 1 ||
		actual.ControllerEndpoint != cfg.ControllerEndpoint || actual.AgentImage != cfg.AgentImage ||
		actual.ControllerServerName != cfg.ControllerServerName || actual.ControllerCACertificate != authority ||
		actual.EnrollmentCACertificate != authority || response.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("registration returned unexpected identity or runtime policy")
	}
	responseValue.EnrollmentCACertificate += string(
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("private")}),
	)
	response = redeem()
	if response.Code != http.StatusServiceUnavailable || response.Body.Len() != 0 {
		t.Fatal("mixed private and public credentials left the registration handler")
	}
}

// A copied command must never identify a certificate for a different origin
// or the enrollment CA itself.
func TestBootstrapPinRequiresTheExactOriginLeaf(t *testing.T) {
	for _, authority := range []bool{false, true} {
		block, _ := pem.Decode([]byte(testCertificate(t, authority)))
		leaf, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		pin, err := serverPin(leaf, "bootstrap.example")
		if authority {
			if err == nil {
				t.Fatal("bootstrap accepted a CA as the serving certificate")
			}
			continue
		}
		if err != nil || !strings.HasPrefix(pin, "sha256:") {
			t.Fatalf("bootstrap did not pin its matching leaf: %v", err)
		}
		if _, err := serverPin(leaf, "another.example"); err == nil {
			t.Fatal("bootstrap advertised a pin for the wrong hostname")
		}
	}
}

func testCertificate(t *testing.T, authority bool) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: authority, BasicConstraintsValid: true,
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Minute),
		KeyUsage: x509.KeyUsageDigitalSignature,
		DNSNames: []string{"bootstrap.example"},
	}
	if authority {
		template.KeyUsage |= x509.KeyUsageCertSign
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}
