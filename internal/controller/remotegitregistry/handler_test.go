package remotegitregistry

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	testService = "svc_01M84NJPX5PRD69MH5ZXHJYEKG"
	testAttempt = "try_01M84NJPX5PRD69MH5ZXHJYEKH"
	testRequest = "op_01M84NJPX5PRD69MH5ZXHJYEKH"
	testOCI     = "application/vnd.oci.image.manifest.v1+json"
)

var testRepositoryPath = "/v2/gitdelivery/" + strings.ToLower(
	testService,
) + "/" + strings.ToLower(
	testRequest,
)

type backendFunc func(context.Context, Resource, Grant, ByteRange) (Content, error)

func (f backendFunc) Open(
	ctx context.Context,
	resource Resource,
	grant Grant,
	selected ByteRange,
) (Content, error) {
	return f(ctx, resource, grant, selected)
}

type fixture struct {
	handler        http.Handler
	peer           *x509.Certificate
	manifest       string
	manifestDigest string
	blob           string
	blobDigest     string
	checks         int
	opens          int
	lastRange      ByteRange
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		peer:     &x509.Certificate{Raw: []byte{1}},
		manifest: `{"schemaVersion":2}`,
		blob:     "fixture blob",
	}
	f.manifestDigest = fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(f.manifest)))
	f.blobDigest = fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(f.blob)))
	f.handler = New(f.authorize, backendFunc(f.open))
	return f
}

func (f *fixture) authorize(
	_ context.Context,
	peer tls.ConnectionState,
	resource Resource,
) (Grant, error) {
	f.checks++
	denial := errs.New(errs.KindStateConflict, "private authorization detail")
	if len(peer.PeerCertificates) != 1 || !peer.PeerCertificates[0].Equal(f.peer) {
		return Grant{}, denial
	}
	if resource.Kind == Probe {
		return Grant{}, nil
	}
	if resource.ServiceID != testService || resource.RequestID != testRequest {
		return Grant{}, denial
	}
	switch {
	case resource.Kind == Manifest && resource.Digest == f.manifestDigest:
		return Grant{
			AttemptID: testAttempt,
			Digest:    f.manifestDigest,
			Size:      int64(len(f.manifest)),
		}, nil
	case resource.Kind == Blob && resource.Digest == f.blobDigest:
		return Grant{AttemptID: testAttempt, Digest: f.blobDigest, Size: int64(len(f.blob))}, nil
	default:
		return Grant{}, denial
	}
}

func (f *fixture) open(
	_ context.Context,
	resource Resource,
	grant Grant,
	selected ByteRange,
) (Content, error) {
	f.opens++
	f.lastRange = selected
	value, mediaType := f.blob, "application/octet-stream"
	if resource.Kind == Manifest {
		value, mediaType = f.manifest, testOCI
	}
	if grant.Digest != resource.Digest || grant.Size != int64(len(value)) {
		return Content{}, errs.New(
			errs.KindStateConflict,
			"fixture saw an unbound registry request",
		)
	}
	content := Content{MediaType: mediaType, Size: selected.Length}
	if !selected.Head {
		content.Body = io.NopCloser(
			strings.NewReader(value[selected.Offset : selected.Offset+selected.Length]),
		)
	}
	return content, nil
}

func verifiedRequest(method, path string, peer *x509.Certificate) *http.Request {
	request := httptest.NewRequest(method, path, nil)
	request.TLS = &tls.ConnectionState{
		HandshakeComplete: true,
		Version:           tls.VersionTLS13,
		PeerCertificates:  []*x509.Certificate{peer},
		VerifiedChains:    [][]*x509.Certificate{{peer}},
	}
	return request
}

// RUN-13 and IMG-01. A private pull reads only granted digest-addressed objects,
// and resumed blob transfers carry the expected immutable extent.
func TestServesAuthorizedGitContent(t *testing.T) {
	f := newFixture(t)
	blobPath := testRepositoryPath + "/blobs/" + f.blobDigest
	for _, test := range []struct {
		name, method, path, header, body, contentRange string
		status, totalOpens                             int
		selected                                       ByteRange
	}{
		{"probe", http.MethodGet, "/v2/", "", "", "", 200, 0, ByteRange{}},
		{"manifest", http.MethodGet, testRepositoryPath + "/manifests/" + f.manifestDigest, "", f.manifest, "",
			200, 1, ByteRange{Length: 19}},
		{"metadata", http.MethodHead, blobPath, "", "", "", 200, 2, ByteRange{Length: 12, Head: true}},
		{"whole blob", http.MethodGet, blobPath, "", f.blob, "", 200, 3, ByteRange{Length: 12}},
		{"closed range", http.MethodGet, blobPath, "bytes=0-3", "fixt", "bytes 0-3/12",
			206, 4, ByteRange{Length: 4, Partial: true}},
		{"resume", http.MethodGet, blobPath, "bytes=8-", "blob", "bytes 8-11/12",
			206, 5, ByteRange{Offset: 8, Length: 4, Partial: true}},
		{"suffix", http.MethodGet, blobPath, "bytes=-4", "blob", "bytes 8-11/12",
			206, 6, ByteRange{Offset: 8, Length: 4, Partial: true}},
		{"clamped end", http.MethodGet, blobPath, "bytes=8-50", "blob", "bytes 8-11/12",
			206, 7, ByteRange{Offset: 8, Length: 4, Partial: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := verifiedRequest(test.method, test.path, f.peer)
			if test.header != "" {
				request.Header.Set("Range", test.header)
			}
			response := httptest.NewRecorder()
			checkedBefore := f.checks
			f.handler.ServeHTTP(response, request)
			if f.checks != checkedBefore+1 || f.opens != test.totalOpens ||
				response.Code != test.status ||
				response.Body.String() != test.body ||
				response.Header().Get("Content-Range") != test.contentRange ||
				response.Header().Get("Content-Length") != fmt.Sprint(test.selected.Length) ||
				f.lastRange != test.selected {
				t.Fatalf(
					"status %d, body %q, headers %v, checks %d, opens %d, extent %+v",
					response.Code,
					response.Body.String(),
					response.Header(),
					f.checks,
					f.opens,
					f.lastRange,
				)
			}
		})
	}
}

// RUN-13 and IMG-01. Scope, peer, method, target and range denials must not
// open the read-only registry backend or reflect internal authorization errors.
func TestDeniedRegistryReadsNeverOpenBackend(t *testing.T) {
	f := newFixture(t)
	blobPath := testRepositoryPath + "/blobs/" + f.blobDigest
	manifestPath := testRepositoryPath + "/manifests/" + f.manifestDigest
	foreignServicePath := strings.Replace(
		blobPath,
		strings.ToLower(testService),
		"svc_01m84njpx5prd69mh5zxhjyekj",
		1,
	)
	foreignRequestPath := strings.Replace(
		blobPath,
		strings.ToLower(testRequest),
		"op_01m84njpx5prd69mh5zxhjyekj",
		1,
	)
	for _, test := range []struct {
		name, path, method   string
		rangeValues          []string
		foreign, unverified  bool
		status, authRequests int
	}{
		{"foreign probe", "/v2/", http.MethodGet, nil, true, false, 403, 1},
		{"foreign blob", blobPath, http.MethodGet, nil, true, false, 403, 1},
		{"unverified leaf", blobPath, http.MethodGet, nil, false, true, 403, 0},
		{"foreign service", foreignServicePath, http.MethodGet, nil, false, false, 403, 1},
		{"foreign request", foreignRequestPath, http.MethodGet, nil, false, false, 403, 1},
		{"other digest", testRepositoryPath + "/blobs/" + f.manifestDigest, http.MethodGet, nil, false, false, 403, 1},
		{"tag", testRepositoryPath + "/manifests/main", http.MethodGet, nil, false, false, 404, 0},
		{"catalog", "/v2/_catalog", http.MethodGet, nil, false, false, 404, 0},
		{"noncanonical escape", strings.Replace(blobPath, "sha256:", "sha256%3A", 1), http.MethodGet, nil,
			false, false, 404, 0},
		{"query", blobPath + "?url=https://other.invalid", http.MethodGet, nil, false, false, 404, 0},
		{"method", blobPath, http.MethodDelete, nil, false, false, 405, 0},
		{"two ranges", blobPath, http.MethodGet, []string{"bytes=0-3,4-5"}, false, false, 416, 1},
		{"two headers", blobPath, http.MethodGet, []string{"bytes=0-3", "bytes=4-5"}, false, false, 416, 1},
		{"bad range", blobPath, http.MethodGet, []string{"bytes=9999-"}, false, false, 416, 1},
		{"overflow range", blobPath, http.MethodGet, []string{"bytes=9223372036854775808-"}, false, false, 416, 1},
		{"manifest range", manifestPath, http.MethodGet, []string{"bytes=0-3"}, false, false, 416, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			peer := f.peer
			if test.foreign {
				peer = &x509.Certificate{Raw: []byte{2}}
			}
			request := verifiedRequest(test.method, test.path, peer)
			if test.unverified {
				request.TLS.VerifiedChains = [][]*x509.Certificate{{{Raw: []byte{2}}}}
			}
			for _, value := range test.rangeValues {
				request.Header.Add("Range", value)
			}
			response := httptest.NewRecorder()
			checksBefore := f.checks
			opensBefore := f.opens
			f.handler.ServeHTTP(response, request)
			if response.Code != test.status || f.opens != opensBefore ||
				f.checks != checksBefore+test.authRequests ||
				strings.Contains(response.Body.String(), "private authorization detail") {
				t.Fatalf("status %d, body %q, authorization calls %d, backend opens %d",
					response.Code, response.Body.String(), f.checks-checksBefore, f.opens)
			}
		})
	}
}

// IMG-01. Even the approved registry cannot substitute equal-length manifest bytes.
func TestRejectsAlteredManifestBeforeResponse(t *testing.T) {
	f := newFixture(t)
	handler := New(
		f.authorize,
		backendFunc(
			func(_ context.Context, _ Resource, _ Grant, selected ByteRange) (Content, error) {
				return Content{
					MediaType: testOCI,
					Size:      selected.Length,
					Body: io.NopCloser(
						strings.NewReader(strings.Replace(f.manifest, "2", "3", 1)),
					),
				}, nil
			},
		),
	)
	request := verifiedRequest(
		http.MethodGet,
		testRepositoryPath+"/manifests/"+f.manifestDigest,
		f.peer,
	)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadGateway ||
		response.Header().Get("Docker-Content-Digest") != "" {
		t.Fatalf("wrong manifest got status %d and headers %v", response.Code, response.Header())
	}
}
