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
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// A saturated Docker peer can still use short requests, other peers can pull,
// and releasing a read makes a slot available to the same verified cert.
func TestBlobStreamsAreBoundedPerVerifiedCertificate(t *testing.T) {
	timeout, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	peer, another := &x509.Certificate{Raw: []byte{1}}, &x509.Certificate{Raw: []byte{2}}
	manifest, blob := `{"schemaVersion":2}`, "blob"
	manifestDigest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(manifest)))
	blobDigest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(blob)))
	blobPath := testRepositoryPath + "/blobs/" + blobDigest
	authorize := func(_ context.Context, _ tls.ConnectionState, resource Resource) (Grant, error) {
		switch resource.Kind {
		case Probe:
			return Grant{}, nil
		case Manifest:
			return Grant{
				AttemptID: testAttempt,
				Digest:    manifestDigest,
				Size:      int64(len(manifest)),
			}, nil
		default:
			return Grant{AttemptID: testAttempt, Digest: blobDigest, Size: int64(len(blob))}, nil
		}
	}
	handler := New(
		authorize,
		backendFunc(
			func(ctx context.Context, resource Resource, _ Grant, r ByteRange) (Content, error) {
				if body, ok := ctx.Value(blockedBlobKey{}).(*blockedBlob); ok {
					return Content{Body: body, Size: r.Length}, nil
				}
				if resource.Kind == Manifest {
					return Content{
						Body:      io.NopCloser(strings.NewReader(manifest)),
						MediaType: testOCI,
						Size:      r.Length,
					}, nil
				}
				return Content{Body: io.NopCloser(strings.NewReader(blob)), Size: r.Length}, nil
			},
		),
	)
	type active struct {
		cancel context.CancelFunc
		result <-chan any
	}
	reads := make([]active, 0, maximumPeerStreams)
	for range maximumPeerStreams {
		body := newBlockedBlob()
		ctx, cancel := context.WithCancel(context.WithValue(timeout, blockedBlobKey{}, body))
		defer cancel()
		request := verifiedRequest(http.MethodGet, blobPath, peer).WithContext(ctx)
		reads = append(reads, active{cancel, startRegistryRead(handler, request)})
		awaitBlockedRead(t, timeout, body)
	}
	requests := []struct {
		method, path string
		peer         *x509.Certificate
		status       int
	}{
		{http.MethodGet, blobPath, peer, http.StatusTooManyRequests},
		{http.MethodHead, blobPath, peer, http.StatusOK},
		{http.MethodGet, testRepositoryPath + "/manifests/" + manifestDigest, peer, http.StatusOK},
		{http.MethodGet, "/v2/", peer, http.StatusOK},
		{http.MethodGet, blobPath, another, http.StatusOK},
	}
	for _, request := range requests {
		response := httptest.NewRecorder()
		handler.ServeHTTP(
			response,
			verifiedRequest(request.method, request.path, request.peer).WithContext(timeout),
		)
		if response.Code != request.status {
			t.Fatalf(
				"%s %s returned %d, want %d",
				request.method,
				request.path,
				response.Code,
				request.status,
			)
		}
	}
	reads[0].cancel()
	awaitAbortedRead(t, timeout, reads[0].result)
	response := httptest.NewRecorder()
	handler.ServeHTTP(
		response,
		verifiedRequest(http.MethodGet, blobPath, peer).WithContext(timeout),
	)
	if response.Code != http.StatusOK {
		t.Fatalf("finished stream did not free its slot: %d", response.Code)
	}
	for _, read := range reads[1:] {
		read.cancel()
		awaitAbortedRead(t, timeout, read.result)
	}
}

// A read blocked in the upstream Body must be closed when its Started grant changes or fails
// revalidation. Returning an HTTP error after the response has started would let a
// client mistake an incomplete blob for a complete response.
func TestBlobGrantChangesCancelTheBackendAndAbortTheResponse(t *testing.T) {
	for _, test := range []struct {
		name    string
		recheck func(string) (Grant, error)
	}{
		{"revoked", func(string) (Grant, error) {
			return Grant{}, errs.New(errs.KindRequestForbidden, "fixture enrollment withdrawn")
		}},
		{"retried", func(digest string) (Grant, error) {
			return Grant{AttemptID: "try_01M84NJPX5PRD69MH5ZXHJYEKJ", Digest: digest, Size: 1}, nil
		}},
	} {
		t.Run(test.name, func(t *testing.T) { checkBlobAbortsOnGrantChange(t, test.recheck) })
	}
}

func checkBlobAbortsOnGrantChange(t *testing.T, recheck func(string) (Grant, error)) {
	t.Helper()
	timeout, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	body := newBlockedBlob()
	digest := "sha256:" + strings.Repeat("a", 64)
	var changed atomic.Bool
	backendContext := make(chan context.Context, 1)
	handler := New(
		func(context.Context, tls.ConnectionState, Resource) (Grant, error) {
			if changed.Load() {
				return recheck(digest)
			}
			return Grant{AttemptID: testAttempt, Digest: digest, Size: 1}, nil
		},
		backendFunc(
			func(ctx context.Context, _ Resource, _ Grant, selected ByteRange) (Content, error) {
				backendContext <- ctx
				return Content{Body: body, Size: selected.Length}, nil
			},
		),
	)
	request := verifiedRequest(http.MethodGet, testRepositoryPath+"/blobs/"+digest,
		&x509.Certificate{Raw: []byte{1}}).WithContext(timeout)
	result := startRegistryRead(handler, request)
	awaitBlockedRead(t, timeout, body)
	changed.Store(true)
	awaitAbortedRead(t, timeout, result)
	if (<-backendContext).Err() == nil || body.closes.Load() != 1 {
		t.Fatal("read retained its upstream context or did not close once")
	}
}

type blockedBlobKey struct{}

type blockedBlob struct {
	started chan struct{}
	closed  chan struct{}
	closes  atomic.Int32
}

func newBlockedBlob() *blockedBlob {
	return &blockedBlob{started: make(chan struct{}), closed: make(chan struct{})}
}

func (body *blockedBlob) Read([]byte) (int, error) {
	close(body.started)
	<-body.closed
	return 0, io.ErrClosedPipe
}

func (body *blockedBlob) Close() error {
	if body.closes.Add(1) == 1 {
		close(body.closed)
	}
	return nil
}

func startRegistryRead(handler http.Handler, request *http.Request) <-chan any {
	result := make(chan any, 1)
	go func() {
		defer func() { result <- recover() }()
		handler.ServeHTTP(httptest.NewRecorder(), request)
	}()
	return result
}

func awaitBlockedRead(t *testing.T, ctx context.Context, body *blockedBlob) {
	t.Helper()
	select {
	case <-body.started:
	case <-ctx.Done():
		t.Fatal("stream did not block in the upstream Body")
	}
}

func awaitAbortedRead(t *testing.T, ctx context.Context, result <-chan any) {
	t.Helper()
	select {
	case failure := <-result:
		if failure != http.ErrAbortHandler {
			t.Fatalf("stream did not abort after committing its headers: %v", failure)
		}
	case <-ctx.Done():
		t.Fatal("cancelled stream did not complete")
	}
}
