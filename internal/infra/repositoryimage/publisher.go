package repositoryimage

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/infra/registryconfiguration"
	"github.com/AlanD20/groundplane/pkg/errs"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const localRegistry = "127.0.0.1:5000"

// PublishInput uses the immutable archive of a completed builder. Repository
// is the canonical managed image repository captured for this build request.
type PublishInput struct {
	Repository string
	Platform   string
	Archive    io.ReaderAt
	Size       int64
}

// Result identifies the exact platform manifest verified from the registry.
type Result struct {
	Digest   string
	Size     int64
	Platform string
}

// Local opens only the installer's private Distribution registry. It does not
// use Docker, give credentials to a build, or create a tag.
type Local struct{}

func (Local) Publish(ctx context.Context, input PublishInput) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	verified, err := verifyArchive(ctx, input)
	if err != nil {
		return Result{}, err
	}
	path, err := repositoryPath(input.Repository, verified.manifestDigest)
	if err != nil {
		return Result{}, err
	}
	settings, err := registryconfiguration.Read(ctx)
	if err != nil {
		return Result{}, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(settings.Certificate) {
		return Result{}, errs.New(errs.KindStateConflict, "private image registry trust is invalid")
	}
	transport := &http.Transport{
		TLSClientConfig:        &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		DialContext:            (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
		TLSHandshakeTimeout:    10 * time.Second,
		ResponseHeaderTimeout:  30 * time.Second,
		IdleConnTimeout:        time.Minute,
		MaxIdleConnsPerHost:    2,
		MaxResponseHeaderBytes: 16 << 10,
		DisableCompression:     true,
	}
	defer transport.CloseIdleConnections()
	registry := newPublisher(localRegistry, transport, settings.Username, settings.Password)
	if err := registry.publish(ctx, path, input.Archive, verified); err != nil {
		return Result{}, err
	}
	return Result{
		Digest: verified.manifestDigest.String(), Size: int64(len(verified.manifest)), Platform: input.Platform,
	}, nil
}

type publisher struct {
	authority string
	http      *http.Client
	username  string
	password  string
}

func newPublisher(authority string, transport http.RoundTripper, username, password string) publisher {
	return publisher{
		authority: authority, username: username, password: password,
		http: &http.Client{
			Transport:     transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func repositoryPath(repository string, manifest digest.Digest) (string, error) {
	if _, _, err := remotefetch.ParseGitReference(repository + "@" + manifest.String()); err != nil {
		return "", err
	}
	return "/v2/" + strings.TrimPrefix(repository, imagefetch.RegistryAuthority+"/"), nil
}

func (registry publisher) publish(
	ctx context.Context,
	path string,
	source io.ReaderAt,
	verified verifiedArchive,
) error {
	for _, blob := range verified.blobs {
		if err := registry.publishBlob(ctx, path, source, blob); err != nil {
			return err
		}
	}
	endpoint := registry.endpoint(path + "/manifests/" + verified.manifestDigest.String())
	content := bytes.NewReader(verified.manifest)
	response, err := registry.request(
		ctx,
		http.MethodPut,
		endpoint,
		content,
		content.Size(),
		ocispec.MediaTypeImageManifest,
	)
	if err != nil {
		return err
	}
	response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		return registryStatus(response.StatusCode)
	}
	if !matchesReportedDigest(response, verified.manifestDigest) {
		return registryIdentityMismatch()
	}
	return registry.verifyManifest(ctx, endpoint, verified)
}

func (registry publisher) verifyManifest(ctx context.Context, endpoint *url.URL, verified verifiedArchive) error {
	response, err := registry.request(ctx, http.MethodGet, endpoint, nil, 0, "")
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return registryStatus(response.StatusCode)
	}
	media, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || media != ocispec.MediaTypeImageManifest ||
		!matchesReportedDigest(response, verified.manifestDigest) {
		return registryIdentityMismatch()
	}
	actual, err := io.ReadAll(io.LimitReader(response.Body, int64(len(verified.manifest))+1))
	if err != nil {
		return registryUnavailable(ctx)
	}
	if !bytes.Equal(actual, verified.manifest) {
		return registryIdentityMismatch()
	}
	return nil
}

func (registry publisher) publishBlob(ctx context.Context, path string, source io.ReaderAt, blob archiveBlob) error {
	exists, err := registry.checkBlob(ctx, path, blob)
	if err != nil || exists {
		return err
	}
	start := registry.endpoint(path + "/blobs/uploads/")
	response, err := registry.request(ctx, http.MethodPost, start, nil, 0, "")
	if err != nil {
		return err
	}
	response.Body.Close()
	if response.StatusCode != http.StatusAccepted {
		return registryStatus(response.StatusCode)
	}
	location, err := registry.uploadLocation(response, start.Path)
	if err != nil {
		return err
	}
	finish := *location
	query := finish.Query()
	query.Set("digest", blob.digest.String())
	finish.RawQuery = query.Encode()
	response, err = registry.request(ctx, http.MethodPut, &finish,
		io.NewSectionReader(source, blob.offset, blob.size), blob.size, "application/octet-stream",
	)
	if err != nil {
		registry.cancelUpload(ctx, location)
		return err
	}
	response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		registry.cancelUpload(ctx, location)
		return registryStatus(response.StatusCode)
	}
	if !matchesReportedDigest(response, blob.digest) {
		return registryIdentityMismatch()
	}
	return nil
}

func (registry publisher) checkBlob(ctx context.Context, path string, blob archiveBlob) (bool, error) {
	response, err := registry.request(
		ctx,
		http.MethodHead,
		registry.endpoint(path+"/blobs/"+blob.digest.String()),
		nil,
		0,
		"",
	)
	if err != nil {
		return false, err
	}
	response.Body.Close()
	switch response.StatusCode {
	case http.StatusNotFound:
		return false, nil
	case http.StatusOK:
		if response.ContentLength != blob.size || !matchesReportedDigest(response, blob.digest) {
			return false, registryIdentityMismatch()
		}
		return true, nil
	default:
		return false, registryStatus(response.StatusCode)
	}
}

var uploadIDPattern = regexp.MustCompile(`^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$`)
var uploadStatePattern = regexp.MustCompile(`^[A-Za-z0-9_=-]+$`)

func (registry publisher) uploadLocation(response *http.Response, prefix string) (*url.URL, error) {
	values := response.Header.Values("Location")
	if len(values) != 1 || len(values[0]) > 4096 {
		return nil, registryIdentityMismatch()
	}
	location, err := url.Parse(values[0])
	if err != nil || location.User != nil || location.Opaque != "" || location.ForceQuery || location.Fragment != "" ||
		location.EscapedPath() != location.Path ||
		(location.IsAbs() && (location.Scheme != "https" || location.Host != registry.authority)) ||
		(!location.IsAbs() && location.Host != "") {
		return nil, registryIdentityMismatch()
	}
	id, found := strings.CutPrefix(location.Path, prefix)
	query, err := url.ParseQuery(location.RawQuery)
	if !found || !uploadIDPattern.MatchString(id) || err != nil || !validUploadState(query) {
		return nil, registryIdentityMismatch()
	}
	verified := registry.endpoint(location.Path)
	verified.RawQuery = query.Encode()
	return verified, nil
}

func validUploadState(query url.Values) bool {
	state := query["_state"]
	return len(query) == 0 || (len(query) == 1 && len(state) == 1 && uploadStatePattern.MatchString(state[0]))
}

func (registry publisher) cancelUpload(ctx context.Context, location *url.URL) {
	cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer done()
	if response, err := registry.request(cleanup, http.MethodDelete, location, nil, 0, ""); err == nil {
		response.Body.Close()
	}
}

func (registry publisher) endpoint(path string) *url.URL {
	return &url.URL{Scheme: "https", Host: registry.authority, Path: path}
}

func (registry publisher) request(ctx context.Context, method string, endpoint *url.URL,
	body io.Reader, size int64, contentType string,
) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, method, endpoint.String(), body)
	if err != nil {
		return nil, errs.New(errs.KindInternal, "managed image registry request is invalid")
	}
	request.SetBasicAuth(registry.username, registry.password)
	request.ContentLength = size
	request.Header.Set("Accept", ocispec.MediaTypeImageManifest)
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	response, err := registry.http.Do(request)
	if err != nil {
		return nil, registryUnavailable(ctx)
	}
	return response, nil
}

func matchesReportedDigest(response *http.Response, expected digest.Digest) bool {
	values := response.Header.Values("Docker-Content-Digest")
	return len(values) == 0 || (len(values) == 1 && values[0] == expected.String())
}

func registryStatus(status int) error {
	if status == http.StatusTooManyRequests || status >= 500 {
		return errs.Newf(errs.KindRequestUnavailable, "managed image registry returned HTTP %d", status)
	}
	return errs.Newf(errs.KindStateConflict, "managed image registry returned HTTP %d", status)
}

func registryUnavailable(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errs.New(errs.KindRequestUnavailable, "managed image registry is unavailable")
}

func registryIdentityMismatch() error {
	return errs.New(errs.KindStateConflict, "managed image registry returned inconsistent content or upload identity")
}
