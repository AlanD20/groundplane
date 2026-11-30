package remotefetch

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	gitTestService = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	gitTestRequest = "op_01ARZ3NDEKTSV4RRFFQ69G5FAW"
)

func TestManagedGitAssignmentRequiresExactScopeAndHost(t *testing.T) {
	repository := imagefetch.RegistryAuthority + "/gitdelivery/" + strings.ToLower(gitTestService+"/"+gitTestRequest)
	digest := "sha256:" + strings.Repeat("a", 64)
	plan := imagefetch.Plan{
		Requested: repository + "@" + digest, Repository: repository, ManifestDigest: digest,
		ConfigDigest: "sha256:" + strings.Repeat("b", 64), Architecture: "amd64",
	}
	_, seal, err := imagefetch.Encode(plan)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	host := workexecution.Identity{
		Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1,
	}
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem), TaskID: ids.New(ids.KindTask),
		Number: 1, Executor: host, Direction: workexecution.Forward, AssignedAt: now, Deadline: now.Add(time.Minute),
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: seal},
	}
	authority := &agentpb.ManagedGitImageAuthority{ServiceId: gitTestService, RequestId: gitTestRequest}
	message, err := EncodeManagedGitAssignment(attempt, plan, authority)
	if err != nil {
		t.Fatal(err)
	}
	got, selected, err := DecodeManagedGitAssignment(message, host)
	if err != nil || got != attempt || selected != plan {
		t.Fatalf("managed assignment failed to round-trip: %v", err)
	}
	if _, _, err := DecodeAssignment(message, host); err == nil {
		t.Fatal("public decoder accepted the managed assignment")
	}
	other := host
	other.HostID = ids.New(ids.KindHost)
	if _, _, err := DecodeManagedGitAssignment(message, other); err == nil {
		t.Fatal("managed decoder accepted another Host")
	}
	message.ManagedGit.RequestId = ids.New(ids.KindOperation)
	if _, _, err := DecodeManagedGitAssignment(message, host); err == nil {
		t.Fatal("managed decoder accepted a mismatched Git deployment")
	}
}

// RUN-13 and IMG-01 bind the exact build output and prevent alternate registry
// namespaces or mutable selections from reaching a remote Host.
func TestParseGitReference(t *testing.T) {
	const prefix = imagefetch.RegistryAuthority + "/gitdelivery/"
	service, request := strings.ToLower(gitTestService), strings.ToLower(gitTestRequest)
	digest := "sha256:" + strings.Repeat("a", 64)
	canonical := prefix + service + "/" + request + "@" + digest
	gotService, gotRequest, err := ParseGitReference(canonical)
	if err != nil || gotService != gitTestService || gotRequest != gitTestRequest {
		t.Fatalf("canonical reference resolved to %q / %q, %v", gotService, gotRequest, err)
	}
	for _, test := range []struct {
		name  string
		value string
	}{
		{"registry alias", strings.Replace(canonical, imagefetch.RegistryAuthority, "localhost:5000", 1)},
		{"another namespace", strings.Replace(canonical, "/gitdelivery/", "/other/", 1)},
		{"mixed case service", prefix + gitTestService + "/" + request + "@" + digest},
		{"wrong service kind", prefix + request + "/" + request + "@" + digest},
		{"wrong request kind", prefix + service + "/" + service + "@" + digest},
		{"missing request prefix", prefix + service + "/" + strings.TrimPrefix(request, "op_") + "@" + digest},
		{"extra path", prefix + service + "/other/" + request + "@" + digest},
		{"tag only", prefix + service + "/" + request + ":main"},
		{"tag and digest", prefix + service + "/" + request + ":main@" + digest},
		{"invalid digest", canonical + "0"},
		{"uppercase digest", prefix + service + "/" + request + "@sha256:" + strings.Repeat("A", 64)},
		{"whitespace", canonical + "\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if service, request, err := ParseGitReference(test.value); service != "" || request != "" ||
				!errors.Is(err, errs.New(errs.KindValidationFailed, "")) {
				t.Fatalf("invalid reference returned %q / %q, %v", service, request, err)
			}
		})
	}
}

// RUN-13 and IMG-01 require that the private path preserve the pinned platform
// manifest and that the existing public path deny private build references.
func TestValidateGitPlanKeepsPublicAndPrivateFetchDistinct(t *testing.T) {
	repository := imagefetch.RegistryAuthority + "/gitdelivery/" + strings.ToLower(gitTestService+"/"+gitTestRequest)
	manifestDigest := "sha256:" + strings.Repeat("a", 64)
	plan := imagefetch.Plan{
		Requested:      repository + "@" + manifestDigest,
		Repository:     repository,
		ManifestDigest: manifestDigest,
		ConfigDigest:   "sha256:" + strings.Repeat("b", 64),
		Architecture:   "arm64",
		Variant:        "v8",
	}
	if err := ValidateGitPlan(plan); err != nil {
		t.Fatal(err)
	}
	if _, err := Reference(plan.Requested); err == nil || ValidatePlan(plan) == nil {
		t.Fatal("public Remote Fetch accepted a private Git build")
	}
	for _, test := range []struct {
		name   string
		mutate func(*imagefetch.Plan)
	}{
		{"tag fallback", func(plan *imagefetch.Plan) { plan.Requested = repository + ":latest" }},
		{"index narrowed to another digest", func(plan *imagefetch.Plan) { plan.ManifestDigest = plan.ConfigDigest }},
		{"repository fallback", func(plan *imagefetch.Plan) { plan.Repository = "docker.io/library/alpine" }},
		{"invalid config digest", func(plan *imagefetch.Plan) { plan.ConfigDigest = "sha256:invalid" }},
		{"unsupported variant", func(plan *imagefetch.Plan) { plan.Variant = "v7" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			altered := plan
			test.mutate(&altered)
			if err := ValidateGitPlan(altered); !errors.Is(err, errs.New(errs.KindValidationFailed, "")) {
				t.Fatalf("invalid Git fetch plan returned %v", err)
			}
		})
	}
}
