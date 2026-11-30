package registryimages

import (
	"context"
	"fmt"
	"io"
	"mime"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/infra/registryconfiguration"
	"github.com/AlanD20/groundplane/pkg/errs"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const dockerManifestMediaType = "application/vnd.docker.distribution.manifest.v2+json"

type GitObjectKind string

const (
	GitManifestObject GitObjectKind = "manifests"
	GitBlobObject     GitObjectKind = "blobs"
)

// GitObjectRange specifies an inclusive range of an already authorized blob.
type GitObjectRange struct {
	Start int64
	End   int64
}

// GitObjectRequest carries an independently authorized repository and its
// digest and size. Repository includes the canonical managed registry authority.
type GitObjectRequest struct {
	Repository string
	Kind       GitObjectKind
	Digest     string
	Size       int64
	Range      *GitObjectRange
	Head       bool
}

// GitObject exposes only validated metadata and an optional bounded GET body.
// The caller must close Body when present.
type GitObject struct {
	Body      io.ReadCloser
	MediaType string
}

// OpenManagedGitObject reads only from the installer-managed registry. The
// caller owns request-level authorization and the lifetime of a streamed read.
func (Local) OpenManagedGitObject(ctx context.Context, input GitObjectRequest) (GitObject, error) {
	if err := input.validate(); err != nil {
		return GitObject{}, err
	}
	settings, err := registryconfiguration.Read(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return GitObject{}, ctx.Err()
		}
		return GitObject{}, gitObjectUnavailable()
	}
	registry, err := newClient(nil, settings.Certificate, settings.Username, settings.Password, runtime.GOARCH)
	if err != nil {
		return GitObject{}, gitObjectUnavailable()
	}
	defer registry.http.CloseIdleConnections()
	transport := registry.http.Transport.(*http.Transport)
	transport.MaxResponseHeaderBytes = 16 << 10
	transport.DisableCompression = true
	transport.DisableKeepAlives = true
	return registry.openManagedGitObject(ctx, input)
}

func (input GitObjectRequest) validate() error {
	_, _, refErr := remotefetch.ParseGitReference(input.Repository + "@" + input.Digest)
	if refErr != nil || input.Size <= 0 ||
		(input.Kind != GitManifestObject && input.Kind != GitBlobObject) ||
		(input.Kind == GitManifestObject && (input.Size > maximumDocumentBytes || input.Range != nil)) ||
		input.Size > maximumGitBlobBytes ||
		(input.Range != nil && (input.Range.Start < 0 || input.Range.End < input.Range.Start ||
			input.Range.End >= input.Size)) {
		return errs.New(errs.KindValidationFailed, "managed Git registry object does not match its bounded selection")
	}
	return nil
}

func (registry *Client) openManagedGitObject(ctx context.Context, input GitObjectRequest) (GitObject, error) {
	if err := input.validate(); err != nil {
		return GitObject{}, err
	}
	if registry.username == "" || registry.password == "" {
		return GitObject{}, gitObjectUnavailable()
	}
	method := http.MethodGet
	if input.Head {
		method = http.MethodHead
	}
	path, _ := strings.CutPrefix(input.Repository, imagefetch.RegistryAuthority)
	address := "https://" + imagefetch.RegistryAuthority + "/v2" + path + "/" + string(input.Kind) + "/" + input.Digest
	request, err := http.NewRequestWithContext(ctx, method, address, nil)
	if err != nil {
		return GitObject{}, gitObjectUnavailable()
	}
	request.Close = true
	request.SetBasicAuth(registry.username, registry.password)
	request.Header.Set("Accept-Encoding", "identity")
	if input.Kind == GitManifestObject {
		request.Header.Set("Accept", ocispec.MediaTypeImageManifest+", "+dockerManifestMediaType)
	}
	if selected := input.Range; selected != nil {
		request.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", selected.Start, selected.End))
	}
	client := *registry.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client.Timeout = time.Duration(imagefetch.TimeoutSeconds) * time.Second
	response, err := client.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return GitObject{}, ctx.Err()
		}
		return GitObject{}, gitObjectUnavailable()
	}
	mediaType, length, err := verifyGitObjectResponse(input, response)
	if err != nil || input.Head {
		_ = response.Body.Close()
		return GitObject{MediaType: mediaType}, err
	}
	return GitObject{Body: &gitObjectBody{body: response.Body, length: length}, MediaType: mediaType}, nil
}

func verifyGitObjectResponse(input GitObjectRequest, response *http.Response) (string, int64, error) {
	status, length, contentRange := http.StatusOK, input.Size, ""
	if selected := input.Range; selected != nil {
		status, length = http.StatusPartialContent, selected.End-selected.Start+1
		contentRange = fmt.Sprintf("bytes %d-%d/%d", selected.Start, selected.End, input.Size)
	}
	if response.StatusCode != status || response.Uncompressed || len(response.TransferEncoding) != 0 ||
		response.ContentLength != length ||
		!exactGitHeader(response.Header, "Content-Length", strconv.FormatInt(length, 10)) ||
		!exactGitHeader(response.Header, "Docker-Content-Digest", input.Digest) ||
		!exactGitHeader(response.Header, "Content-Range", contentRange) {
		return "", 0, gitObjectUnavailable()
	}
	if encodings := response.Header.Values("Content-Encoding"); len(encodings) > 0 &&
		(len(encodings) != 1 || encodings[0] != "identity") {
		return "", 0, gitObjectUnavailable()
	}
	contentType := response.Header.Values("Content-Type")
	if len(contentType) != 1 {
		return "", 0, gitObjectUnavailable()
	}
	mediaType, _, err := mime.ParseMediaType(contentType[0])
	if err != nil ||
		(input.Kind == GitManifestObject &&
			mediaType != ocispec.MediaTypeImageManifest && mediaType != dockerManifestMediaType) ||
		(input.Kind == GitBlobObject && mediaType != "application/octet-stream") {
		return "", 0, gitObjectUnavailable()
	}
	return mediaType, length, nil
}

func exactGitHeader(header http.Header, name, value string) bool {
	values := header.Values(name)
	if value == "" {
		return len(values) == 0
	}
	return len(values) == 1 && values[0] == value
}

type gitObjectBody struct {
	body   io.ReadCloser
	length int64
}

func (body *gitObjectBody) Read(p []byte) (int, error) {
	if body.length == 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > body.length {
		p = p[:body.length]
	}
	n, err := body.body.Read(p)
	body.length -= int64(n)
	if err == io.EOF && body.length > 0 {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func (body *gitObjectBody) Close() error {
	return body.body.Close()
}

func gitObjectUnavailable() error {
	return errs.New(
		errs.KindStateConflict,
		"managed Git registry object is unavailable or does not match its selection",
	)
}
