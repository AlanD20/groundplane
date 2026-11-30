package registryimages

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/registry"
	"github.com/moby/moby/client"
)

// RUN-13 and IMG-01 exercise exact Docker pull authority and observation after
// uncertain execution. Agent pulls rely on daemon TLS, and recovery is read-only.
func TestManagedGitExecutionPullsWithoutControllerCredentials(t *testing.T) {
	const repository = imagefetch.RegistryAuthority +
		"/gitdelivery/svc_01arz3ndektsv4rrffq69g5fav/op_01arz3ndektsv4rrffq69g5faw"
	plan := imagefetch.Plan{
		Repository: repository, ManifestDigest: "sha256:" + strings.Repeat("a", 64),
		ConfigDigest: "sha256:" + strings.Repeat("b", 64), Architecture: "arm64", Variant: "v8",
	}
	plan.Requested = plan.Reference()
	for _, test := range []struct {
		name        string
		fetch       bool
		credentials bool
		present     bool
		mismatch    bool
	}{
		{name: "remote pull", fetch: true},
		{name: "local managed pull still authenticates", fetch: true, credentials: true},
		{name: "read-only observation of installed image", present: true},
		{name: "read-only observation of missing image"},
		{name: "read-only rejection of changed config", present: true, mismatch: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			pulls := 0
			transport := registryTransport(func(request *http.Request) (*http.Response, error) {
				status, body := http.StatusOK, ""
				switch {
				case request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/images/create"):
					pulls++
					if !test.fetch {
						t.Fatal("observation attempted a pull")
					}
					query := request.URL.Query()
					if query.Get("fromImage") != plan.Repository || query.Get("tag") != plan.ManifestDigest ||
						query.Get("platform") != "linux/arm64/v8" {
						t.Fatal("Docker pull exceeded the sealed image and platform")
					}
					header := request.Header.Get(registry.AuthHeader)
					if test.credentials {
						value, err := base64.URLEncoding.DecodeString(header)
						var auth registry.AuthConfig
						if err != nil || json.Unmarshal(value, &auth) != nil || auth.Username != "groundplane" ||
							auth.Password != "fixture" || auth.ServerAddress != imagefetch.RegistryAuthority {
							t.Fatal("ordinary managed pull lost its registry credentials")
						}
					} else if header != "" {
						t.Fatal("remote pull sent explicit registry auth")
					}
					body = "{\"status\":\"Downloaded\"}\n"
				case request.Method == http.MethodGet &&
					strings.HasSuffix(request.URL.Path, "/images/"+plan.Reference()+"/json"):
					if !test.present && pulls == 0 {
						status, body = http.StatusNotFound, `{"message":"image missing"}`
						break
					}
					observed := image.InspectResponse{
						ID: plan.ConfigDigest, Os: "linux", Architecture: plan.Architecture, Variant: plan.Variant,
						RepoDigests: []string{plan.Reference()},
					}
					if test.mismatch {
						observed.ID = "sha256:" + strings.Repeat("c", 64)
					}
					raw, err := json.Marshal(observed)
					if err != nil {
						t.Fatal(err)
					}
					body = string(raw)
				default:
					t.Fatalf("unexpected Docker operation: %s", request.Method)
				}
				header := make(http.Header)
				header.Set("Content-Type", "application/json")
				return &http.Response{
					StatusCode: status,
					Header:     header,
					Body:       io.NopCloser(strings.NewReader(body)),
				}, nil
			})
			engine, err := client.New(client.WithHost("http://docker.fixture"), client.WithAPIVersion("1.55"),
				client.WithHTTPClient(&http.Client{Transport: transport}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := engine.Close(); err != nil {
					t.Error(err)
				}
			})
			client := &Client{engine: engine, architecture: plan.Architecture}
			if test.credentials {
				client.username, client.password = "groundplane", "fixture"
			}
			got, err := client.executeRemoteImage(context.Background(), plan, test.fetch)
			if test.mismatch || !test.present && !test.fetch {
				if err == nil || got != "" || pulls != 0 {
					t.Fatalf("invalid observation returned %q, %v or issued a pull", got, err)
				}
			} else if err != nil || got != plan.ConfigDigest || (pulls == 1) != test.fetch {
				t.Fatalf("exact remote execution returned %q, %v, pulls=%d", got, err, pulls)
			}
		})
	}
}
