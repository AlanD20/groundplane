package softwarepreparation

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestResolveRejectsConsoleSourceRefBeforeRemoteResolution(t *testing.T) {
	t.Parallel()
	preparer := &Preparer{}
	_, err := preparer.Resolve(context.Background(), ResolveInput{
		Selection: SelectionConsole, SourceKind: SourceRef, OriginalRef: "main", Platform: HostPlatform(),
	})
	if err == nil || !strings.Contains(err.Error(), "published release") {
		t.Fatalf("Resolve Console-only source ref error = %v", err)
	}
}

// All captures one immutable commit for the three outputs, with no independent
// release lookups that can observe different source revisions.
func TestResolveAllCapturesOneSourceCommit(t *testing.T) {
	t.Parallel()
	commit := strings.Repeat("a", 40)
	requests := 0
	preparer := &Preparer{
		http: &http.Client{Transport: sourceRoundTrip(func(request *http.Request) (*http.Response, error) {
			requests++
			if request.URL.String() != "https://api.github.com/repos/AlanD20/groundplane/commits/main" {
				t.Fatalf("unexpected source authority lookup %s", request.URL)
			}
			payload := fmt.Sprintf(`{"sha":%q,"commit":{"committer":{"date":"2026-10-10T12:00:00Z"}}}`, commit)
			return &http.Response{
				StatusCode: http.StatusOK,
				Request:    request,
				Body:       io.NopCloser(strings.NewReader(payload)),
			}, nil
		})},
	}
	source, err := preparer.Resolve(context.Background(), ResolveInput{
		Selection: SelectionAll, SourceKind: SourceRef, OriginalRef: "main", Platform: HostPlatform(),
	})
	if err != nil || source.ResolvedSHA != commit || requests != 1 {
		t.Fatalf("All source = %v, requests = %d, err = %v", source.ResolvedSHA, requests, err)
	}
}

func TestResolveAgentReleaseSealsTheDownloadedManifest(t *testing.T) {
	t.Parallel()
	const tag = "agent/v0.0.2"
	const repository = "ghcr.io/aland20/groundplane-agent@sha256:"
	image := repository + strings.Repeat("a", 64)
	manifest := fmt.Sprintf(`{"tag":%q,"image":%q}`, tag, image)
	for name, served := range map[string]string{
		"verified": manifest,
		"changed":  strings.Replace(manifest, image, repository+strings.Repeat("b", 64), 1),
	} {
		t.Run(name, func(t *testing.T) {
			preparer := &Preparer{
				http: &http.Client{Transport: sourceRoundTrip(func(request *http.Request) (*http.Response, error) {
					var content string
					switch request.URL.Path {
					case "/repos/AlanD20/groundplane/commits/" + tag:
						content = fmt.Sprintf(`{"sha":%q,"commit":{"committer":{"date":"2026-10-10T12:00:00Z"}}}`,
							strings.Repeat("c", 40))
					case "/repos/AlanD20/groundplane/releases/tags/" + tag:
						content = fmt.Sprintf(`{"tag_name":%q,"assets":[{"name":"agent.json","size":%d,"digest":%q}]}`,
							tag, len(manifest), sha256Value([]byte(manifest)))
					case "/AlanD20/groundplane/releases/download/" + tag + "/agent.json":
						content = served
					default:
						t.Fatalf("unexpected release lookup %s", request.URL)
					}
					return &http.Response{StatusCode: http.StatusOK, Request: request,
						Body: io.NopCloser(strings.NewReader(content)), ContentLength: int64(len(content))}, nil
				})},
			}
			reference, err := preparer.ResolveAgentRelease(t.Context(), tag)
			if served == manifest {
				if err != nil || reference != image {
					t.Fatalf("ResolveAgentRelease = %q, %v", reference, err)
				}
			} else if err == nil || reference != "" {
				t.Fatalf("changed release asset accepted = %q, %v", reference, err)
			}
		})
	}
}

type sourceRoundTrip func(*http.Request) (*http.Response, error)

func (transport sourceRoundTrip) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}
