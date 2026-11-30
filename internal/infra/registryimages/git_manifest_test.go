package registryimages

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	digest "github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// RUN-13 and IMG-01: a private Git grant lists only content owned by a pinned
// platform image. Wrong content, indices, and foreign blobs cannot gain a grant.
func TestManagedGitResolutionBindsExactSameRegistryBlobs(t *testing.T) {
	const repository = "/gitdelivery/svc_01arz3ndektsv4rrffq69g5fav/op_01arz3ndektsv4rrffq69g5faw"
	const registry = imagefetch.RegistryAuthority
	layer := ocispec.Descriptor{
		Digest: digest.FromString("fixture compressed layer"), Size: 512, MediaType: ocispec.MediaTypeImageLayerGzip,
	}
	for _, test := range []struct {
		name        string
		arch        string
		index       bool
		mutate      func(*ocispec.Manifest)
		badManifest bool
		badConfig   bool
		success     bool
	}{
		{name: "exact image", arch: "amd64", success: true},
		{name: "another platform", arch: "arm64"},
		{name: "index", arch: "amd64", index: true},
		{name: "manifest digest mismatch", arch: "amd64", badManifest: true},
		{name: "config digest mismatch", arch: "amd64", badConfig: true},
		{name: "foreign layer", arch: "amd64", mutate: func(manifest *ocispec.Manifest) {
			manifest.Layers[0].URLs = []string{"https://foreign.invalid/layer"}
		}},
		{name: "conflicting layer sizes", arch: "amd64", mutate: func(manifest *ocispec.Manifest) {
			manifest.Layers[1].Size++
		}},
		{name: "oversized layer", arch: "amd64", mutate: func(manifest *ocispec.Manifest) {
			manifest.Layers[0].Size = 1 << 62
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := gitRegistryJSON(
				t,
				ocispec.Image{Platform: ocispec.Platform{Architecture: test.arch, OS: "linux"}},
			)
			configDigest := digest.FromBytes(config)
			manifest := ocispec.Manifest{
				Versioned: specs.Versioned{SchemaVersion: 2}, MediaType: ocispec.MediaTypeImageManifest,
				Config: ocispec.Descriptor{
					Digest: configDigest, Size: int64(len(config)), MediaType: ocispec.MediaTypeImageConfig,
				},
				Layers: []ocispec.Descriptor{layer, layer},
			}
			if test.mutate != nil {
				test.mutate(&manifest)
			}
			body := gitRegistryJSON(t, manifest)
			if test.index {
				body = gitRegistryJSON(t, ocispec.Index{
					Versioned: specs.Versioned{SchemaVersion: 2}, MediaType: ocispec.MediaTypeImageIndex,
					Manifests: []ocispec.Descriptor{{
						Digest: digest.FromBytes(
							body,
						), Size: int64(len(body)), MediaType: ocispec.MediaTypeImageManifest,
						Platform: &ocispec.Platform{Architecture: "amd64", OS: "linux"},
					}},
				})
			}
			manifestDigest := digest.FromBytes(body)
			if test.badManifest {
				manifestDigest = digest.FromString("wrong manifest")
			}
			requested := registry + repository + "@" + manifestDigest.String()
			configRequests := 0
			transport := registryTransport(func(request *http.Request) (*http.Response, error) {
				username, password, ok := request.BasicAuth()
				if request.URL.Host != registry || request.URL.Scheme != "https" || request.Method != http.MethodGet ||
					!ok || username != "gp" || password != "fixture" {
					t.Fatal("unexpected registry authority or authentication")
				}
				var value []byte
				switch request.URL.Path {
				case "/v2" + repository + "/manifests/" + manifestDigest.String():
					value = body
				case "/v2" + repository + "/blobs/" + configDigest.String():
					configRequests++
					value = config
					if test.badConfig {
						value = append([]byte(" "), value...)
					}
				default:
					t.Fatal("ungranted blob or manifest was requested")
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(value))}, nil
			})
			client := &Client{
				http: &http.Client{Transport: transport}, username: "gp", password: "fixture", architecture: "amd64",
			}
			plan, resolved, err := client.resolveGitManifest(context.Background(), requested)
			blobs := resolved.Blobs
			if !test.success {
				if err == nil || plan != (imagefetch.Plan{}) || resolved.Size != 0 || len(blobs) != 0 {
					t.Fatalf("invalid content was granted: %+v, %+v, %v", plan, blobs, err)
				}
				if (test.index || test.badManifest) && configRequests != 0 {
					t.Fatal("invalid manifest permitted a config lookup")
				}
				return
			}
			want := []GitBlob{{Digest: configDigest.String(), Size: int64(len(config))},
				{Digest: layer.Digest.String(), Size: layer.Size}}
			if err != nil || plan.Reference() != requested || plan.ConfigDigest != configDigest.String() ||
				resolved.Size != int64(len(body)) || !slices.Equal(blobs, want) || configRequests != 1 {
				t.Fatalf("manifest did not grant its exact unique blobs: %+v, %+v, %v", plan, blobs, err)
			}
		})
	}
}

func gitRegistryJSON(t *testing.T, document any) []byte {
	t.Helper()
	raw, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
