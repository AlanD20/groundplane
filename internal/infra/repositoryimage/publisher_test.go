package repositoryimage

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	digest "github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const testUploadID = "f81d4fae-7dec-11d0-a765-00a0c91e6bf6"

type archiveFixture struct {
	files      map[string][]byte
	manifest   ocispec.Descriptor
	config     ocispec.Descriptor
	layer      ocispec.Descriptor
	repository string
}

func newArchiveFixture(t *testing.T, configArchitecture string) archiveFixture {
	t.Helper()
	version := specs.Versioned{SchemaVersion: 2}
	platform := ocispec.Platform{OS: "linux", Architecture: "amd64"}
	files := map[string][]byte{}
	add := func(mediaType string, content []byte) ocispec.Descriptor {
		id := digest.FromBytes(content)
		files[blobName(id)] = content
		return ocispec.Descriptor{MediaType: mediaType, Digest: id, Size: int64(len(content))}
	}
	archiveLayer := writeArchive(t, map[string][]byte{"app.txt": []byte("candidate build marker\n")}).Bytes()
	layer := add(ocispec.MediaTypeImageLayer, archiveLayer)
	config := add(ocispec.MediaTypeImageConfig, encodeFixture(t, ocispec.Image{
		Platform: ocispec.Platform{OS: "linux", Architecture: configArchitecture},
		RootFS:   ocispec.RootFS{Type: "layers", DiffIDs: []digest.Digest{layer.Digest}},
	}))
	manifest := add(ocispec.MediaTypeImageManifest, encodeFixture(t, ocispec.Manifest{
		Versioned: version, MediaType: ocispec.MediaTypeImageManifest, Config: config, Layers: []ocispec.Descriptor{layer},
	}))
	manifest.Platform = &platform
	files[ocispec.ImageIndexFile] = encodeFixture(t, ocispec.Index{
		Versioned: version, MediaType: ocispec.MediaTypeImageIndex, Manifests: []ocispec.Descriptor{manifest},
	})
	files[ocispec.ImageLayoutFile] = encodeFixture(t, ocispec.ImageLayout{Version: ocispec.ImageLayoutVersion})
	repository := imagefetch.RegistryAuthority + "/gitdelivery/" +
		strings.ToLower(ids.New(ids.KindService)) + "/" + strings.ToLower(ids.New(ids.KindOperation))
	return archiveFixture{files: files, manifest: manifest, config: config, layer: layer, repository: repository}
}

func encodeFixture(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func writeArchive(t *testing.T, files map[string][]byte) *bytes.Buffer {
	t.Helper()
	var data bytes.Buffer
	writer := tar.NewWriter(&data)
	for _, name := range slices.Sorted(maps.Keys(files)) {
		content := files[name]
		if err := writer.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(content))}); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write(content); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return &data
}

func TestArchiveRejectsUnverifiedImageBeforeRegistryAccess(t *testing.T) {
	fixture := newArchiveFixture(t, "amd64")
	differentConfig := newArchiveFixture(t, "arm64")
	for _, test := range []struct {
		name     string
		platform string
		change   func(map[string][]byte)
	}{
		{name: "wrong architecture", platform: "linux/arm64"},
		{name: "config architecture differs from index", change: func(files map[string][]byte) {
			clear(files)
			maps.Copy(files, differentConfig.files)
		}},
		{name: "same-size corrupted layer", change: func(files map[string][]byte) {
			name := blobName(fixture.layer.Digest)
			files[name] = bytes.Clone(files[name])
			files[name][len(files[name])/2] ^= 1
		}},
		{name: "same-size corrupted config", change: func(files map[string][]byte) {
			name := blobName(fixture.config.Digest)

			files[name] = bytes.Replace(files[name], []byte("amd64"), []byte("arm64"), 1)
		}},
		{name: "alternate position of same file", change: func(files map[string][]byte) {
			files["./index.json"] = files["index.json"]
		}},
		{name: "unreferenced layer", change: func(files map[string][]byte) {
			content := []byte("unreferenced blob")
			files[blobName(digest.FromBytes(content))] = content
		}},
		{name: "unexpected path", change: func(files map[string][]byte) {
			files["blobs/../unrecognized"] = []byte("unrecognized")
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			files := maps.Clone(fixture.files)
			if test.change != nil {
				test.change(files)
			}
			platform := test.platform
			if platform == "" {
				platform = "linux/amd64"
			}
			data := writeArchive(t, files).Bytes()
			_, err := verifyArchive(t.Context(), PublishInput{
				Repository: fixture.repository, Platform: platform, Archive: bytes.NewReader(data), Size: int64(len(data)),
			})
			if err == nil {
				t.Fatal("unverified OCI archive was accepted")
			}
		})
	}
}

type registryTransport func(*http.Request) (*http.Response, error)

func (transport registryTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func registryResponse(status int, content []byte) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(content)), Header: make(http.Header),
		ContentLength: int64(len(content))}
}

func TestPublishUsesOnlyDigestRoutesAndVerifiesReadback(t *testing.T) {
	fixture := newArchiveFixture(t, "amd64")
	data := writeArchive(t, fixture.files).Bytes()
	archive := bytes.NewReader(data)
	verified, err := verifyArchive(t.Context(), PublishInput{
		Repository: fixture.repository, Platform: "linux/amd64", Archive: archive, Size: int64(len(data)),
	})
	if err != nil {
		t.Fatal(err)
	}
	path := "/v2/" + strings.TrimPrefix(fixture.repository, imagefetch.RegistryAuthority+"/")
	manifestResource := path + "/manifests/" + fixture.manifest.Digest.String()
	start := path + "/blobs/uploads/"
	uploaded := make(map[digest.Digest][]byte)
	var reads, writes, uploads int
	var replaceReadback bool
	registry := newPublisher(localRegistry, registryTransport(func(request *http.Request) (*http.Response, error) {
		user, pass, _ := request.BasicAuth()
		if request.URL.Scheme != "https" || request.URL.Host != localRegistry || user != "test-user" ||
			pass != "test-password" {
			t.Fatal("registry request escaped its trusted endpoint or lost authentication")
		}
		if request.URL.Path == manifestResource {
			switch request.Method {
			case http.MethodPut:
				writes++
				body, err := io.ReadAll(request.Body)
				if err != nil || len(uploaded) != 2 ||
					!bytes.Equal(body, fixture.files[blobName(fixture.manifest.Digest)]) ||
					request.Header.Get("Content-Type") != ocispec.MediaTypeImageManifest {
					t.Fatal("publisher did not seal exact OCI bytes after both blobs")
				}
				return registryResponse(http.StatusCreated, nil), nil
			case http.MethodGet:
				reads++
				body := fixture.files[blobName(fixture.manifest.Digest)]
				if replaceReadback {
					body = bytes.Clone(body)
					body[len(body)/2] ^= 1
				}
				response := registryResponse(http.StatusOK, body)
				response.Header.Set("Content-Type", ocispec.MediaTypeImageManifest)
				response.Header.Set("Docker-Content-Digest", fixture.manifest.Digest.String())
				return response, nil
			}
		}
		if request.Method == http.MethodHead && strings.HasPrefix(request.URL.Path, path+"/blobs/sha256:") {
			target := digest.Digest(strings.TrimPrefix(request.URL.Path, path+"/blobs/"))
			body, ok := uploaded[target]
			if !ok {
				return registryResponse(http.StatusNotFound, nil), nil
			}
			response := registryResponse(http.StatusOK, nil)
			response.ContentLength = int64(len(body))
			response.Header.Set("Docker-Content-Digest", target.String())
			return response, nil
		}
		if request.Method == http.MethodPost && request.URL.Path == start {
			response := registryResponse(http.StatusAccepted, nil)
			response.Header.Set("Location", "https://"+localRegistry+start+testUploadID+"?_state=opaque")
			return response, nil
		}
		if request.Method == http.MethodPut && request.URL.Path == start+testUploadID {
			uploads++
			body, err := io.ReadAll(request.Body)
			target := digest.Digest(request.URL.Query().Get("digest"))
			if err != nil || digest.FromBytes(body) != target || request.URL.Query().Get("_state") != "opaque" ||
				request.ContentLength != int64(len(body)) {
				t.Fatal("publisher did not submit the exact compressed blob bytes to their continuation")
			}
			uploaded[target] = body
			return registryResponse(http.StatusCreated, nil), nil
		}
		t.Fatalf("unexpected method or non-digest publication: %s %s", request.Method, request.URL.Path)
		return nil, nil
	}), "test-user", "test-password")
	if err := registry.publish(t.Context(), path, archive, verified); err != nil {
		t.Fatal(err)
	}
	if reads != 1 || writes != 1 || uploads != 2 {
		t.Fatal("publication did not include both blobs, one manifest and independent readback")
	}
	replaceReadback = true
	if err := registry.publish(t.Context(), path, archive, verified); err == nil {
		t.Fatal("publisher accepted a readback with the expected header and altered bytes")
	}
	if uploads != 2 {
		t.Fatal("retry uploaded blobs already present at the exact digest")
	}
}

func TestBlobUploadRejectsAContinuationOutsideTheCapturedRepository(t *testing.T) {
	const path = "/v2/gitdelivery/service/request"
	for _, location := range []string{
		"https://outside.invalid" + path + "/blobs/uploads/" + testUploadID,
		"/v2/other/repository/blobs/uploads/" + testUploadID,
		path + "/blobs/uploads/" + testUploadID + "?_state=one&_state=two",
	} {
		calls := 0
		registry := newPublisher(localRegistry, registryTransport(func(request *http.Request) (*http.Response, error) {
			calls++
			switch request.Method {
			case http.MethodHead:
				return registryResponse(http.StatusNotFound, nil), nil
			case http.MethodPost:
				response := registryResponse(http.StatusAccepted, nil)
				response.Header.Set("Location", location)
				return response, nil
			default:
				t.Fatalf("unexpected registry request after invalid upload location: %s", request.Method)
				return nil, nil
			}
		}), "test-user", "test-password")
		content := []byte("layer")
		blob := archiveBlob{archivePart: archivePart{size: int64(len(content))}, digest: digest.FromBytes(content)}
		if err := registry.publishBlob(t.Context(), path, bytes.NewReader(content), blob); err == nil || calls != 2 {
			t.Fatal("publisher followed an invalid registry continuation")
		}
	}
}
