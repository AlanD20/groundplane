// Package remotegitregistry serves only image content granted to an enrolled remote Agent.
package remotegitregistry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
)

type Kind uint8

const (
	Probe Kind = iota + 1
	Manifest
	Blob
)

const (
	maximumManifestBytes = 4 << 20
	maximumBlobBytes     = 16 << 30
	registryVersion      = "registry/2.0"
)

// Resource identifies one canonical Git image object. Probe has no object identity.
type Resource struct {
	Kind      Kind
	ServiceID string
	RequestID string
	Digest    string
}

// Grant identifies the exact Started attempt and immutable whole object.
type Grant struct {
	AttemptID string
	Digest    string
	Size      int64
}

// Authorize must resolve the exact peer against active enrollment on every call
// and check its permission for the resource. TLS verification alone cannot grant access.
type Authorize func(context.Context, tls.ConnectionState, Resource) (Grant, error)

// ByteRange describes the selected response. Head requests metadata and no response body.
type ByteRange struct {
	Offset  int64
	Length  int64
	Partial bool
	Head    bool
}

// Content describes a validated backend response. Size is the selected response size.
type Content struct {
	Body      io.ReadCloser
	MediaType string
	Size      int64
}

// Backend opens the exact object on the managed registry. It must validate the
// upstream status, digest, length, and Content-Range against the request and grant.
type Backend interface {
	Open(context.Context, Resource, Grant, ByteRange) (Content, error)
}

type handler struct {
	authorize Authorize
	backend   Backend
	streams   peerStreams
}

func New(authorize Authorize, backend Backend) http.Handler {
	return &handler{authorize: authorize, backend: backend}
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Docker-Distribution-API-Version", registryVersion)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	peer := verifiedTLS(r)
	if peer == nil || h.authorize == nil || h.backend == nil {
		http.Error(w, "registry access denied", http.StatusForbidden)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "registry method not allowed", http.StatusMethodNotAllowed)
		return
	}
	resource, ok := resourceForRequest(r)
	if !ok {
		http.NotFound(w, r)
		return
	}
	grant, err := h.authorize(r.Context(), *peer, resource)
	if err != nil || !grantAllows(resource, grant) {
		http.Error(w, "registry access denied", http.StatusForbidden)
		return
	}
	if resource.Kind == Probe {
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
		return
	}
	selected, ok := selectByteRange(r, resource.Kind, grant.Size)
	if !ok {
		w.Header().Set("Content-Range", "bytes */"+strconv.FormatInt(grant.Size, 10))
		http.Error(w, "registry range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	if resource.Kind == Blob && !selected.Head {
		h.serveBlob(w, r, *peer, resource, grant, selected)
		return
	}
	h.serveContent(w, r, resource, grant, selected)
}

func verifiedTLS(r *http.Request) *tls.ConnectionState {
	if r.TLS == nil || !r.TLS.HandshakeComplete || r.TLS.Version < tls.VersionTLS13 ||
		len(r.TLS.PeerCertificates) == 0 {
		return nil
	}
	leaf := r.TLS.PeerCertificates[0]
	if leaf == nil || len(leaf.Raw) == 0 {
		return nil
	}
	for _, chain := range r.TLS.VerifiedChains {
		if len(chain) != 0 && chain[0] != nil && leaf.Equal(chain[0]) {
			return r.TLS
		}
	}
	return nil
}

func resourceForRequest(r *http.Request) (Resource, bool) {
	if r.URL == nil || r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.RawPath != "" ||
		r.URL.Opaque != "" || r.URL.EscapedPath() != r.URL.Path {
		return Resource{}, false
	}
	if r.URL.Path == "/v2/" {
		return Resource{Kind: Probe}, true
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v2/gitdelivery/")
	parts := strings.SplitN(path, "/", 5)
	if !ok || len(parts) != 4 {
		return Resource{}, false
	}
	resource := Resource{Digest: parts[3]}
	switch parts[2] {
	case "manifests":
		resource.Kind = Manifest
	case "blobs":
		resource.Kind = Blob
	default:
		return Resource{}, false
	}
	serviceID, requestID, err := remotefetch.ParseGitReference(
		imagefetch.RegistryAuthority + "/gitdelivery/" + parts[0] + "/" + parts[1] + "@" + resource.Digest,
	)
	if err != nil {
		return Resource{}, false
	}
	resource.ServiceID, resource.RequestID = serviceID, requestID
	return resource, true
}

func grantAllows(resource Resource, grant Grant) bool {
	if resource.Kind == Probe {
		return grant == (Grant{})
	}
	if ids.Validate(ids.KindAttempt, grant.AttemptID) != nil || grant.Digest != resource.Digest ||
		grant.Size <= 0 ||
		grant.Size > maximumBlobBytes {
		return false
	}
	return resource.Kind != Manifest || grant.Size <= maximumManifestBytes
}

func (h *handler) serveContent(
	w http.ResponseWriter,
	r *http.Request,
	resource Resource,
	grant Grant,
	selected ByteRange,
) {
	content, err := h.backend.Open(r.Context(), resource, grant, selected)
	streaming := resource.Kind == Blob && !selected.Head
	if content.Body != nil {
		if streaming {
			finish := closeOnCancellation(r.Context(), content.Body)
			defer finish()
		} else {
			defer func() { _ = content.Body.Close() }()
		}
	}
	if streaming && r.Context().Err() != nil {
		http.Error(w, "registry access denied", http.StatusForbidden)
		return
	}
	mediaType, valid := responseMediaType(resource.Kind, content.MediaType)
	if err != nil || !valid || content.Size != selected.Length ||
		(!selected.Head && content.Body == nil) {
		http.Error(w, "registry content unavailable", http.StatusBadGateway)
		return
	}
	var body io.Reader = content.Body
	if streaming {
		body = streamReader{ctx: r.Context(), body: body}
	}
	if resource.Kind == Manifest && !selected.Head {
		document, err := io.ReadAll(io.LimitReader(content.Body, selected.Length+1))
		if err != nil || int64(len(document)) != selected.Length ||
			!manifestMatches(document, grant.Digest) {
			http.Error(w, "registry content unavailable", http.StatusBadGateway)
			return
		}
		body = bytes.NewReader(document)
	}
	w.Header().Set("Content-Type", mediaType)
	w.Header().Set("Content-Length", strconv.FormatInt(selected.Length, 10))
	w.Header().Set("Docker-Content-Digest", grant.Digest)
	if resource.Kind == Blob {
		w.Header().Set("Accept-Ranges", "bytes")
	}
	if selected.Partial {
		w.Header().Set("Content-Range", selected.contentRange(grant.Size))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	if !selected.Head {
		if _, err := io.CopyN(w, body, selected.Length); err != nil {
			// The reply has already started and its advertised bytes are incomplete.
			panic(http.ErrAbortHandler)
		}
	}
}

func manifestMatches(document []byte, digest string) bool {
	sum := sha256.Sum256(document)
	return digest == "sha256:"+hex.EncodeToString(sum[:])
}

func responseMediaType(kind Kind, mediaType string) (string, bool) {
	if kind == Blob {
		return "application/octet-stream", true
	}
	switch mediaType {
	case "application/vnd.oci.image.manifest.v1+json",
		"application/vnd.docker.distribution.manifest.v2+json":
		return mediaType, true
	default:
		return "", false
	}
}
