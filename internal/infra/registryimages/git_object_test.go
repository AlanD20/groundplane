package registryimages

import (
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestManagedGitObjectUsesOnlyExactBackendSelection(t *testing.T) {
	const repository = imagefetch.RegistryAuthority + "/gitdelivery/svc_01arz3ndektsv4rrffq69g5fav/op_01arz3ndektsv4rrffq69g5faw"
	const payload = "fixture"
	pinned := digest.FromString(payload).String()
	for _, test := range []struct {
		name      string
		input     GitObjectRequest
		body      string
		wantRange string
		status    int
		length    int64
		mime      string
	}{
		{"manifest", GitObjectRequest{Repository: repository, Kind: GitManifestObject, Digest: pinned,
			Size: 7}, payload, "", http.StatusOK, 7, ocispec.MediaTypeImageManifest},
		{"blob HEAD", GitObjectRequest{Repository: repository, Kind: GitBlobObject, Digest: pinned,
			Size: 7, Head: true}, "", "", http.StatusOK, 7, "application/octet-stream"},
		{"blob range", GitObjectRequest{Repository: repository, Kind: GitBlobObject, Digest: pinned,
			Size: 7, Range: &GitObjectRange{Start: 2, End: 5}}, "xtur", "bytes=2-5",
			http.StatusPartialContent, 4, "application/octet-stream"},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := &observedGitObjectBody{Reader: strings.NewReader(test.body)}
			requests := 0
			registry := &Client{
				username: "fixture", password: "secret",
				http: &http.Client{
					Transport: registryTransport(func(request *http.Request) (*http.Response, error) {
						requests++
						method := http.MethodGet
						if test.input.Head {
							method = http.MethodHead
						}
						username, password, ok := request.BasicAuth()
						path := strings.TrimPrefix(repository, imagefetch.RegistryAuthority)
						if request.Method != method || request.URL.Scheme != "https" ||
							request.URL.Host != imagefetch.RegistryAuthority ||
							request.URL.Path != "/v2"+path+"/"+string(test.input.Kind)+"/"+pinned ||
							request.URL.RawQuery != "" || request.Header.Get("Range") != test.wantRange ||
							request.Header.Get("Accept-Encoding") != "identity" || !ok ||
							username != "fixture" || password != "secret" {
							t.Fatal("request did not use its exact installed backend selection")
						}
						response := gitObjectFixtureResponse(test.status, test.length, pinned, test.mime, body)
						if test.status == http.StatusPartialContent {
							response.Header.Set("Content-Range", "bytes 2-5/7")
						}
						// The result exposes no arbitrary response headers.
						response.Header.Set("X-Backend-Private", "secret")
						return response, nil
					}),
				},
			}
			result, err := registry.openManagedGitObject(t.Context(), test.input)
			if err != nil || result.MediaType != test.mime || requests != 1 {
				t.Fatalf("exact object failed: %v", err)
			}
			if test.input.Head {
				if result.Body != nil || !body.closed {
					t.Fatal("HEAD left its backend body open")
				}
				return
			}
			raw, err := io.ReadAll(result.Body)
			if err != nil || string(raw) != test.body {
				t.Fatalf("unexpected streamed body %q, %v", raw, err)
			}
			if err := result.Body.Close(); err != nil || !body.closed {
				t.Fatal("closing the authorized stream did not close the backend response")
			}
		})
	}
}

func TestManagedGitObjectRejectsRedirectAndUnverifiedMetadata(t *testing.T) {
	const repository = imagefetch.RegistryAuthority + "/gitdelivery/svc_01arz3ndektsv4rrffq69g5fav/op_01arz3ndektsv4rrffq69g5faw"
	pinned := digest.FromString("fixture").String()
	input := GitObjectRequest{Repository: repository, Kind: GitBlobObject, Digest: pinned,
		Size: 7, Range: &GitObjectRange{Start: 2, End: 5}}
	for _, test := range []struct {
		name   string
		change func(*http.Response)
	}{
		{"redirect", func(response *http.Response) {
			response.StatusCode = http.StatusTemporaryRedirect
			response.Header.Set("Location", "https://another.invalid/private")
		}},
		{"ignored range", func(response *http.Response) { response.StatusCode = http.StatusOK }},
		{"wrong total", func(response *http.Response) { response.Header.Set("Content-Range", "bytes 2-5/8") }},
		{"different digest", func(response *http.Response) {
			response.Header.Set("Docker-Content-Digest", digest.FromString("another object").String())
		}},
		{"duplicate digest", func(response *http.Response) { response.Header.Add("Docker-Content-Digest", pinned) }},
		{"unexpected content encoding", func(response *http.Response) {
			response.Header.Set("Content-Encoding", "gzip")
		}},
		{"unbounded length", func(response *http.Response) { response.Header.Del("Content-Length") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := &observedGitObjectBody{Reader: strings.NewReader("xtur")}
			requests := 0
			registry := &Client{username: "fixture", password: "secret", http: &http.Client{
				Transport: registryTransport(func(_ *http.Request) (*http.Response, error) {
					requests++
					if requests != 1 {
						t.Fatal("backend redirect was followed")
					}
					response := gitObjectFixtureResponse(
						http.StatusPartialContent,
						4,
						pinned,
						"application/octet-stream",
						body,
					)
					response.Header.Set("Content-Range", "bytes 2-5/7")
					test.change(response)
					return response, nil
				}),
			}}
			result, err := registry.openManagedGitObject(t.Context(), input)
			if err == nil || result.Body != nil || requests != 1 || !body.closed ||
				strings.Contains(err.Error(), "another.invalid") {
				t.Fatalf("unverified response escaped backend boundary: %v", err)
			}
		})
	}
}

func TestManagedGitObjectBoundsBodyAndRejectsNoncanonicalSelection(t *testing.T) {
	const repository = imagefetch.RegistryAuthority + "/gitdelivery/svc_01arz3ndektsv4rrffq69g5fav/op_01arz3ndektsv4rrffq69g5faw"
	input := GitObjectRequest{
		Repository: repository,
		Kind:       GitBlobObject,
		Digest:     digest.FromString("fjord").String(),
		Size:       5,
	}
	requests := 0
	body := "fj"
	registry := &Client{username: "fixture", password: "secret", http: &http.Client{
		Transport: registryTransport(func(_ *http.Request) (*http.Response, error) {
			requests++
			return gitObjectFixtureResponse(http.StatusOK, input.Size, input.Digest, "application/octet-stream",
				io.NopCloser(strings.NewReader(body))), nil
		}),
	}}
	invalid := input
	invalid.Repository = repository + "/../another"
	if _, err := registry.openManagedGitObject(t.Context(), invalid); err == nil || requests != 0 {
		t.Fatal("a noncanonical repository reached the registry")
	}
	result, err := registry.openManagedGitObject(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(result.Body); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short stream settled without truncation error: %v", err)
	}
	_ = result.Body.Close()
	body = "fjord extra bytes"
	result, err = registry.openManagedGitObject(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	if raw, err := io.ReadAll(result.Body); err != nil || string(raw) != "fjord" {
		t.Fatalf("registry body escaped selection length: %q, %v", raw, err)
	}
}

type observedGitObjectBody struct {
	io.Reader
	closed bool
}

func (body *observedGitObjectBody) Close() error {
	body.closed = true
	return nil
}

func gitObjectFixtureResponse(status int, length int64, digest, mediaType string, body io.ReadCloser) *http.Response {
	header := make(http.Header)
	header.Set("Content-Length", strconv.FormatInt(length, 10))
	header.Set("Content-Type", mediaType)
	header.Set("Docker-Content-Digest", digest)
	return &http.Response{StatusCode: status, ContentLength: length, Header: header, Body: body}
}
