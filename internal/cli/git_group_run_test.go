package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/cli/apiclient"
	clicommon "github.com/AlanD20/groundplane/internal/cli/common"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestGitGroupStartSendsReviewedSourcesAndPreservesReplayKey(t *testing.T) {
	env, group, run := ids.New(ids.KindEnvironment), ids.New(ids.KindReleaseGroup), ids.New(ids.KindOperation)
	review := api.GitGroupRunReview{EnvironmentID: env, GroupID: group, ReviewID: "sha256:" + strings.Repeat("a", 64),
		Sources: []api.GitGroupReviewSource{
			{
				GitGroupReviewedSource: api.GitGroupReviewedSource{
					ServiceID: ids.New(ids.KindService),
					Commit:    strings.Repeat("b", 40),
				},
			},
			{
				GitGroupReviewedSource: api.GitGroupReviewedSource{
					ServiceID: ids.New(ids.KindService),
					Commit:    strings.Repeat("c", 40),
				},
			},
		}}
	reviewJSON, err := json.Marshal(review)
	if err != nil {
		t.Fatal(err)
	}
	const key = "repeat-reviewed-git-group"
	requests := 0
	client := apiclient.New("http://groundplane.test")
	client.HTTP.Transport = gitGroupRoundTrip(func(request *http.Request) (*http.Response, error) {
		requests++
		path := "/api/v1/environments/" + env + "/release-groups/" + group + "/git-runs"
		if request.Method != http.MethodPost || request.URL.Path != path ||
			request.Header.Get("Idempotency-Key") != key {
			t.Fatalf("unexpected start request: %s %s %v", request.Method, request.URL.Path, request.Header)
		}
		var input api.GitGroupRunStart
		if err := json.NewDecoder(request.Body).Decode(&input); err != nil {
			t.Fatal(err)
		}
		want := api.GitGroupRunStart{ReviewID: review.ReviewID, Sources: []api.GitGroupReviewedSource{
			{ServiceID: review.Sources[0].ServiceID, Commit: review.Sources[0].Commit},
			{ServiceID: review.Sources[1].ServiceID, Commit: review.Sources[1].Commit},
		}}
		if !reflect.DeepEqual(input, want) {
			t.Fatalf("start changed the reviewed sources: %+v", input)
		}
		body := `{"id":"` + run + `","group_id":"` + group + `","environment_id":"` + env + `"}`
		return &http.Response{StatusCode: http.StatusAccepted, Body: io.NopCloser(strings.NewReader(body)),
			Header: http.Header{"Content-Type": {"application/json"}}}, nil
	})
	for range 2 {
		var output bytes.Buffer
		command := newReleaseGroupCmd()
		command.SetContext(context.WithValue(t.Context(), appKey{}, &App{
			Client: client, Scope: Scope{Environment: env, AsID: true},
			Out: clicommon.NewWriter(clicommon.FormatJSON, true, &output),
		}))
		command.SetIn(bytes.NewReader(reviewJSON))
		command.SetArgs([]string{"git-run", "start", group, "--review", "-", "--idempotency-key", key})
		if err := command.Execute(); err != nil || !strings.Contains(output.String(), run) {
			t.Fatalf("start output = %s, error = %v", output.String(), err)
		}
	}
	if requests != 2 {
		t.Fatalf("expected exactly two attempts with one replay key, got %d", requests)
	}
}

type gitGroupRoundTrip func(*http.Request) (*http.Response, error)

func (transport gitGroupRoundTrip) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}
