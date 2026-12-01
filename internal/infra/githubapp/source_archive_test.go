package githubapp

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestSourceArchivePinsRepositoryAndCommitWithoutForwardingCredentials(t *testing.T) {
	const (
		commit        = "123456789abcdef0123456789abcdef012345678"
		archiveHost   = "https://codeload.github.com"
		archivePath   = "/team/app/legacy.tar.gz/"
		archivePrefix = archiveHost + archivePath
		download      = "?token=short-lived-test-download"
		token         = "fixture-source-token"
	)
	key := manifestTestKey(t)
	var archive bytes.Buffer
	zipper := gzip.NewWriter(&archive)
	if _, err := zipper.Write([]byte("source archive fixture")); err != nil {
		t.Fatal(err)
	}
	if err := zipper.Close(); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name         string
		commit       string
		location     string
		downloadCode int
		calls        int
		wantError    bool
	}{
		{"exact commit", commit, archivePrefix + commit + download, http.StatusOK, 4, false},
		{"branch instead of SHA", "main", "", 0, 0, true},
		{"different repository", commit, archiveHost + "/team/other/legacy.tar.gz/" + commit, 0, 3, true},
		{"different commit", commit, archivePrefix + strings.Repeat("a", 40), 0, 3, true},
		{"untrusted archive host", commit, "https://other.invalid" + archivePath + commit, 0, 3, true},
		{"another redirect", commit, archivePrefix + commit + download, http.StatusFound, 4, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requests := 0
			client := &Client{appID: "42", key: key, http: newHTTPClient()}
			client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				requests++
				if requests <= 3 && (request.URL.Scheme != "https" || request.URL.Host != "api.github.com") {
					t.Fatal("source authority did not go to the fixed API host")
				}
				switch requests {
				case 1:
					if request.Method != http.MethodPost || request.URL.Path != "/app/installations/51/access_tokens" {
						t.Fatal("source retrieval did not mint an installation token")
					}
					var input installationTokenParams
					if err := json.NewDecoder(request.Body).Decode(&input); err != nil ||
						!slices.Equal(input.RepositoryIDs, []int64{17}) ||
						input.Permissions != (installationPermissions{Contents: "read", Metadata: "read"}) {
						t.Fatalf(
							"source token did not have only the required repository permissions: %+v, %v",
							input,
							err,
						)
					}
					return pullRequestResponse(http.StatusCreated, fmt.Sprintf(
						`{"token":"%s","expires_at":%q}`, token, time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
					)), nil
				case 2:
					if request.Method != http.MethodGet || request.URL.Path != "/installation/repositories" ||
						request.Header.Get("Authorization") != "Bearer "+token {
						t.Fatal("source repository identity was not checked using the restricted token")
					}
					return pullRequestResponse(
						http.StatusOK,
						`{"total_count":1,"repositories":[{"id":17,"name":"app","default_branch":"main","owner":{"login":"team"}}]}`,
					), nil
				case 3:
					if request.Method != http.MethodGet || request.URL.Path != "/repos/team/app/tarball/"+commit ||
						request.Header.Get("Authorization") != "Bearer "+token {
						t.Fatal("source was not requested at the exact pinned commit")
					}
					return &http.Response{StatusCode: http.StatusFound, Body: http.NoBody,
						Header: http.Header{"Location": {tc.location}}}, nil
				case 4:
					if request.Method != http.MethodGet || request.URL.String() != tc.location ||
						request.Header.Get("Authorization") != "" || request.Header.Get("Cookie") != "" {
						t.Fatal("archive download forwarded credentials or used the wrong URL")
					}
					return &http.Response{StatusCode: tc.downloadCode,
						Header:        http.Header{"Location": {"https://other.invalid/archive"}},
						ContentLength: int64(archive.Len()), Body: io.NopCloser(bytes.NewReader(archive.Bytes())),
					}, nil
				default:
					t.Fatal("source request followed an unexpected redirect")
					return nil, nil
				}
			})
			var destination bytes.Buffer
			err := client.WriteSourceArchive(
				t.Context(),
				Scope{InstallationID: 51, RepositoryID: 17},
				tc.commit,
				&destination,
			)
			if requests != tc.calls || (err != nil) != tc.wantError {
				t.Fatalf("source retrieval made %d requests and returned %v", requests, err)
			}
			if tc.wantError {
				if destination.Len() != 0 || strings.Contains(err.Error(), download) {
					t.Fatal("failed source retrieval forwarded unexpected data or exposed download authority")
				}
			} else if !bytes.Equal(destination.Bytes(), archive.Bytes()) {
				t.Fatal("retrieval changed the archive")
			}
		})
	}
}

func TestCopySourceArchiveCapsUnknownLength(t *testing.T) {
	for _, trailing := range []int64{0, 1} {
		body := io.MultiReader(
			strings.NewReader("\x1f\x8b\x08"),
			io.LimitReader(zeroArchiveBytes{}, maxSourceArchiveBytes-3+trailing),
		)
		var destination archiveByteCount
		err := copySourceArchive(t.Context(), &destination, &http.Response{ContentLength: -1, Body: io.NopCloser(body)})
		if int64(destination) != maxSourceArchiveBytes {
			t.Fatalf("archive copy wrote %d bytes, want exactly %d", destination, maxSourceArchiveBytes)
		}
		kind, _ := errs.KindOf(err)
		if (trailing == 0 && err != nil) || (trailing == 1 && kind != errs.KindValidationFailed) {
			t.Fatalf("archive with %d trailing bytes returned %v", trailing, err)
		}
	}
}

type zeroArchiveBytes struct{}

func (zeroArchiveBytes) Read(buffer []byte) (int, error) {
	clear(buffer)
	return len(buffer), nil
}

type archiveByteCount int64

func (count *archiveByteCount) Write(buffer []byte) (int, error) {
	*count += archiveByteCount(len(buffer))
	return len(buffer), nil
}
