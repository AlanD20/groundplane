package publicingress

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrivateOriginClient uses the same approved mTLS connection for published
// application traffic and the Controller's independently observed route probe.
type PrivateOriginClient struct {
	address   string
	transport *http.Transport
}

func NewPrivateOriginClient(dialer *PrivateRelayDialer) (*PrivateOriginClient, error) {
	if dialer == nil || !validPrivateOrigin(dialer.destination) {
		return nil, errs.New(errs.KindValidationFailed, "private origin client requires its approved relay")
	}
	return &PrivateOriginClient{address: dialer.destination.String(), transport: &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, errs.New(errs.KindStateConflict, "private origin requires authenticated TLS")
		},
		DialTLSContext: dialer.DialTLSContext, ResponseHeaderTimeout: 60 * time.Second,
		MaxResponseHeaderBytes: 64 << 10, IdleConnTimeout: 90 * time.Second, MaxIdleConnsPerHost: 64,
	}}, nil
}

// Forward sends only an already authorized route to the approved origin. The
// caller selects the route from its applied journal and enforces local peer
// authority before handing over the request.
func (client *PrivateOriginClient) Forward(request *http.Request, route PrivateOriginRoute) (*http.Response, error) {
	if client == nil || request == nil || request.URL == nil || request.Method == http.MethodConnect ||
		!route.Serving || request.URL.Path == PrivateOriginChallengePath ||
		strings.EqualFold(request.URL.Path, privateOriginReadinessPath) {
		return nil, errs.New(errs.KindStateConflict, "private origin route is unavailable for serving")
	}
	request = request.Clone(request.Context())
	request.URL.Scheme, request.URL.Host, request.URL.User = "https", client.address, nil
	request.RequestURI = ""
	request.Host = route.Host
	if request.Header == nil {
		request.Header = make(http.Header)
	}
	privateOriginHeaders(request.Header, route)
	return client.transport.RoundTrip(request)
}

// Probe checks an independently generated nonce and the entire captured origin
// observation. TCP reachability alone does not acknowledge an active Release.
func (client *PrivateOriginClient) Probe(ctx context.Context, route PrivateOriginRoute) (PrivateOriginProof, error) {
	if client == nil || ctx == nil {
		return PrivateOriginProof{}, errs.New(
			errs.KindValidationFailed,
			"private origin probe requires its approved relay",
		)
	}
	nonce := make([]byte, 32)
	if _, err := rand.Read(nonce); err != nil {
		return PrivateOriginProof{}, errs.Wrap(errs.KindInternal, err)
	}
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	endpoint := url.URL{Scheme: "https", Host: client.address, Path: PrivateOriginChallengePath}
	request, err := http.NewRequestWithContext(probe, http.MethodPost, endpoint.String(), nil)
	if err != nil {
		return PrivateOriginProof{}, errs.Wrap(errs.KindInternal, err)
	}
	request.Host = route.Host
	privateOriginHeaders(request.Header, route)
	encoded := hex.EncodeToString(nonce)
	request.Header.Set(PrivateOriginNonceHeader, encoded)
	response, err := client.transport.RoundTrip(request)
	if err != nil {
		return PrivateOriginProof{}, errs.New(errs.KindStateConflict, "private origin challenge could not be verified")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return PrivateOriginProof{}, errs.New(
			errs.KindStateConflict,
			"private origin did not accept the captured publication",
		)
	}
	return readPrivateOriginProof(response.Body, route, encoded)
}

func privateOriginHeaders(headers http.Header, route PrivateOriginRoute) {
	stripPrivateOriginHeaders(headers)
	headers.Set(PrivateOriginTokenHeader, hex.EncodeToString(route.Token[:]))
	headers.Set(PrivateOriginRevisionHeader, strconv.FormatUint(route.Revision, 10))
}

func readPrivateOriginProof(body io.Reader, route PrivateOriginRoute, nonce string) (PrivateOriginProof, error) {
	const maximumProofBytes = 4096
	invalid := errs.New(errs.KindStateConflict, "private origin proof differs from the captured publication")
	raw, err := io.ReadAll(io.LimitReader(body, maximumProofBytes+1))
	if err != nil || len(raw) > maximumProofBytes {
		return PrivateOriginProof{}, invalid
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var proof PrivateOriginProof
	if err := decoder.Decode(&proof); err != nil || !errors.Is(decoder.Decode(&struct{}{}), io.EOF) ||
		proof.Nonce != nonce || proof.Revision != route.Revision || proof.Host != route.Host || proof.Path != route.Path ||
		proof.ReleaseID != route.ReleaseID || proof.ProxyDigest != route.ProxyDigest || proof.Workload != route.Workload {
		return PrivateOriginProof{}, invalid
	}
	return proof, nil
}
