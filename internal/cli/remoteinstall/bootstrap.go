package remoteinstall

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	redeemPath               = "/api/v1/agent-bootstrap/redeem"
	maximumReply             = 128 << 10
	maximumRegistrationToken = 256
)

type response struct {
	remotehost.Identity
	Certificate             string `json:"certificate"`
	ControllerEndpoint      string `json:"controller_endpoint"`
	ControllerServerName    string `json:"controller_server_name"`
	ControllerCACertificate string `json:"controller_ca_certificate"`
	EnrollmentCACertificate string `json:"enrollment_ca_certificate"`
	AgentImage              string `json:"agent_image"`
	VolumeRoot              string `json:"volume_root,omitempty"`
}

type bootstrap struct {
	endpoint url.URL
	pin      [sha256.Size]byte
}

func parseBootstrap(origin, fingerprint string) (bootstrap, error) {
	address, err := url.Parse(origin)
	if err != nil || address.Scheme != "https" || address.Hostname() == "" || address.User != nil ||
		address.RawQuery != "" || address.ForceQuery || address.Fragment != "" || address.RawPath != "" ||
		(address.Path != "" && address.Path != "/") || address.Opaque != "" {
		return bootstrap{}, errs.New(
			errs.KindValidationFailed,
			"Use the HTTPS registration address issued by the Controller",
		)
	}
	hexPin, valid := strings.CutPrefix(fingerprint, "sha256:")
	raw, err := hex.DecodeString(hexPin)
	if !valid || err != nil || len(raw) != sha256.Size || hexPin != strings.ToLower(hexPin) {
		return bootstrap{}, errs.New(
			errs.KindValidationFailed,
			"Use the SHA-256 certificate pin issued by the Controller",
		)
	}
	address.Path = redeemPath
	return bootstrap{endpoint: *address, pin: [sha256.Size]byte(raw)}, nil
}

func (server bootstrap) redeem(ctx context.Context, host string, csr []byte, token []byte) (response, error) {
	if len(token) < 16 || len(token) > maximumRegistrationToken || bytes.IndexFunc(token, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			c == '-' || c == '_' || c == '.')
	}) != -1 {
		return response{}, errs.New(errs.KindValidationFailed, "The registration secret is invalid")
	}
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: server.endpoint.Hostname(),
		// VerifyConnection trusts only the exact leaf key from the operator's
		// command and still verifies hostname, validity and server key usage.
		InsecureSkipVerify: true,
		VerifyConnection:   server.verify,
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig, TLSHandshakeTimeout: 5 * time.Second}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 20 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	body, err := json.Marshal(struct {
		HostID string `json:"host_id"`
		CSR    string `json:"csr"`
	}{HostID: host, CSR: string(csr)})
	if err != nil {
		return response{}, errs.Wrap(errs.KindInternal, err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return response{}, errs.Wrap(errs.KindInternal, err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+string(token))
	reply, err := client.Do(request)
	if err != nil {
		return response{}, errs.New(
			errs.KindRequestUnavailable,
			"Could not verify or reach the Controller's registration listener",
		)
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusOK {
		return response{}, errs.Newf(
			errs.KindRequestForbidden,
			"The Controller did not redeem the registration (HTTP %d)",
			reply.StatusCode,
		)
	}
	raw, err := io.ReadAll(io.LimitReader(reply.Body, maximumReply+1))
	if err != nil || len(raw) > maximumReply {
		return response{}, errs.New(
			errs.KindRequestFailed,
			"The Controller's registration response is unreadable or oversized",
		)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return response{}, errs.New(errs.KindRequestFailed, "The Controller returned an invalid registration response")
	}
	result, err := jcs.Decode[response](canonical)
	if err != nil {
		return response{}, errs.New(errs.KindRequestFailed, "The Controller returned an invalid registration response")
	}
	return result, nil
}

func (server bootstrap) verify(state tls.ConnectionState) error {
	if len(state.PeerCertificates) == 0 {
		return untrusted()
	}
	leaf := state.PeerCertificates[0]
	if sha256.Sum256(leaf.RawSubjectPublicKeyInfo) != server.pin || leaf.IsCA {
		return untrusted()
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: server.endpoint.Hostname()}); err != nil {
		return untrusted()
	}
	return nil
}

func untrusted() error {
	return errs.New(errs.KindRequestForbidden, "The Controller certificate does not match the registration command")
}
