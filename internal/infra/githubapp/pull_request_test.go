package githubapp

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPullRequestUsesLiveSameRepositorySource(t *testing.T) {
	t.Parallel()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	const head = "123456789abcdef0123456789abcdef012345678"
	const token = "fixture-token"
	scope := Scope{InstallationID: 51, RepositoryID: 17}
	tests := []struct {
		name       string
		number     int64
		baseRepo   int64
		headRepo   int64
		base       string
		sha        string
		state      string
		status     int
		wantSource bool
		wantClosed bool
	}{
		{"open", 12, 17, 17, "main", head, "open", http.StatusOK, true, false},
		{"closed", 12, 17, 17, "main", head, "closed", http.StatusOK, true, true},
		{"fork with matching branch name", 12, 17, 93, "main", head, "open", http.StatusOK, false, false},
		{"wrong base repository", 12, 93, 17, "main", head, "closed", http.StatusOK, false, false},
		{"deleted head repository", 12, 17, 0, "main", "", "closed", http.StatusOK, false, true},
		{"retargeted base", 12, 17, 17, "other", head, "open", http.StatusOK, false, false},
		{"retargeted base on close", 12, 17, 17, "other", head, "closed", http.StatusOK, false, true},
		{"different PR number", 13, 17, 17, "main", head, "closed", http.StatusOK, false, false},
		{"invalid head commit", 12, 17, 17, "main", strings.ToUpper(head), "open", http.StatusOK, false, false},
		{"zero head commit", 12, 17, 17, "main", strings.Repeat("0", 40), "open", http.StatusOK, false, false},
		{"unknown state", 12, 17, 17, "main", head, "unknown", http.StatusOK, false, false},
		{"failed read", 12, 17, 17, "main", head, "closed", http.StatusBadGateway, false, false},
	}
	for _, scenario := range tests {
		t.Run(scenario.name, func(t *testing.T) {
			calls := 0
			client := &Client{appID: "42", key: key, http: &http.Client{
				Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					if request.URL.Scheme != "https" || request.URL.Host != "api.github.com" {
						t.Fatal("request escaped fixed GitHub API endpoint")
					}
					switch calls {
					case 1:
						if request.Method != http.MethodPost ||
							request.URL.Path != "/app/installations/51/access_tokens" {
							t.Fatal("did not mint authority for the approved installation")
						}
						var params installationTokenParams
						want := installationTokenParams{
							RepositoryIDs: []int64{17},
							Permissions: installationPermissions{
								Metadata: "read", PullRequests: "read",
							},
						}
						if err := json.NewDecoder(request.Body).Decode(&params); err != nil ||
							!reflect.DeepEqual(params, want) {
							t.Fatalf("wrong installation scope or privileges: %+v, %v", params, err)
						}
						return pullRequestResponse(http.StatusCreated, fmt.Sprintf(
							`{"token":"%s","expires_at":"%s"}`,
							token,
							time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
						)), nil
					case 2:
						if request.Method != http.MethodGet || request.URL.Path != "/installation/repositories" ||
							request.Header.Get("Authorization") != "Bearer "+token {
							t.Fatal("did not verify repository identity through the restricted token")
						}
						return pullRequestResponse(
							http.StatusOK,
							`{"total_count":1,"repositories":[{"id":17,"name":"app","default_branch":"main","owner":{"login":"team"}}]}`,
						), nil
					case 3:
						if request.Method != http.MethodGet || request.URL.Path != "/repos/team/app/pulls/12" ||
							request.Header.Get("Authorization") != "Bearer "+token {
							t.Fatal("did not read the exact pull request through the restricted token")
						}
						headRef := "null"
						if scenario.headRepo != 0 {
							headRef = fmt.Sprintf(
								`{"ref":"topic/preview","sha":%q,"repo":{"id":%d}}`, scenario.sha, scenario.headRepo,
							)
						}
						body := fmt.Sprintf(
							`{"number":%d,"state":%q,"base":{"ref":%q,"repo":{"id":%d}},"head":%s}`,
							scenario.number, scenario.state, scenario.base, scenario.baseRepo, headRef,
						)
						return pullRequestResponse(scenario.status, body), nil
					default:
						t.Fatal("unexpected request")
						return nil, nil
					}
				}),
			}}
			got, err := client.PullRequest(t.Context(), scope, 12, "main")
			if calls != 3 {
				t.Fatalf("made %d live API requests, want 3", calls)
			}
			if !scenario.wantSource {
				if err == nil || got != (PullRequest{}) {
					t.Fatalf("accepted unapproved pull request metadata: %+v, %v", got, err)
				}
			} else {
				want := PullRequest{Number: 12, BaseRepositoryID: 17, HeadRepositoryID: 17,
					BaseRef: "main", HeadRef: "topic/preview", HeadSHA: head, State: scenario.state}
				if err != nil || got != want {
					t.Fatalf("expected live verified metadata: got %+v, %v", got, err)
				}
			}
			calls = 0
			err = client.VerifyPullRequestClosed(t.Context(), scope, 12)
			if calls != 3 || (err == nil) != scenario.wantClosed {
				t.Fatalf(
					"closed proof got error %v after %d live requests, want closed %t",
					err,
					calls,
					scenario.wantClosed,
				)
			}
			calls = 0
			observed, err := client.ObservePullRequest(t.Context(), scope, 12)
			wantObservation := scenario.status == http.StatusOK && scenario.number == 12 && scenario.baseRepo == 17 &&
				(scenario.state == "closed" || (scenario.state == "open" && (scenario.headRepo != 17 || scenario.sha == head)))
			if calls != 3 || (err == nil) != wantObservation {
				t.Fatalf(
					"live observation got %+v, %v after %d requests, expected success %t",
					observed,
					err,
					calls,
					wantObservation,
				)
			}
			if wantObservation && (scenario.state == "closed" || scenario.headRepo != 17) && observed.HeadSHA != "" {
				t.Fatal("ineligible provider result exposed a dispatchable SHA")
			}
		})
	}
}

func pullRequestResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}
