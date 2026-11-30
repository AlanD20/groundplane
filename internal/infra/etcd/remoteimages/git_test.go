package remoteimages

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitPlanBindsManifestScopeAndBlobs(t *testing.T) {
	plan := testGitPlan()
	change, err := PreparePlan(plan)
	if err != nil {
		t.Fatal(err)
	}
	reader := testPlanReader(t, change)
	stored, err := ReadPlan(t.Context(), reader, plan.TaskID, 7)
	if err != nil || stored.Revision != 5 || stored.Record.Git == nil || stored.Record.Git.Scope != plan.Git.Scope ||
		!slices.Equal(stored.Record.Git.Blobs, plan.Git.Blobs) {
		t.Fatalf("stored plan lost exact Git authority: %#v, %v", stored, err)
	}
	for _, test := range []struct {
		name string
		edit func(*Plan)
	}{
		{"Git plan requires authority", func(plan *Plan) { plan.Git = nil }},
		{"immutable request", func(plan *Plan) { plan.Git.RequestID = ids.New(ids.KindOperation) }},
		{"immutable service", func(plan *Plan) { plan.Git.ServiceID = ids.New(ids.KindService) }},
		{"complete scoped target", func(plan *Plan) { plan.Git.Scope.TenantID = "" }},
		{"captured serving Release", func(plan *Plan) { plan.Git.ServingReleaseID = ids.New(ids.KindService) }},
		{"exact requested manifest", func(plan *Plan) { plan.Image.ManifestDigest = testDigest("f") }},
		{"manifest has a recorded size", func(plan *Plan) { plan.Git.ManifestSize = 0 }},
		{"bounded manifest size", func(plan *Plan) { plan.Git.ManifestSize = maxGitDocumentBytes + 1 }},
		{"exact config descriptor", func(plan *Plan) { plan.Git.Blobs[0].Digest = testDigest("f") }},
		{"valid SHA256 blob digest", func(plan *Plan) { plan.Git.Blobs[1].Digest = "sha256:bad" }},
		{"unique blob descriptors", func(plan *Plan) { plan.Git.Blobs[1] = plan.Git.Blobs[0] }},
		{"positive blob size", func(plan *Plan) { plan.Git.Blobs[1].Size = 0 }},
		{"bounded total blob size", func(plan *Plan) { plan.Git.Blobs[1].Size = maxGitBlobBytes }},
	} {
		t.Run(test.name, func(t *testing.T) {
			altered := testGitPlan()
			test.edit(&altered)
			if _, err := PreparePlan(altered); err == nil {
				t.Fatal("accepted invalid Git plan")
			}
			durable, err := recordcodec.Encode("remote-image-plan", altered)
			if err != nil {
				t.Fatal(err)
			}
			reader := imageRecordReader{key: PlanKey(altered.TaskID), value: durable}
			if _, err := ReadPlan(t.Context(), reader, altered.TaskID, 7); err == nil {
				t.Fatal("returned invalid persisted Git plan")
			}
		})
	}
}

func TestOldPublicPlanWithoutGitReadsAndRemainsPublic(t *testing.T) {
	plan := testGitPlan()
	plan.Git = nil
	plan.Image.Repository = "docker.io/library/alpine"
	plan.Image.Requested = plan.Image.Reference()
	legacy := struct {
		TaskID   string                 `json:"task_id"`
		Executor workexecution.Identity `json:"executor"`
		Image    imagefetch.Plan        `json:"image"`
	}{TaskID: plan.TaskID, Executor: plan.Executor, Image: plan.Image}
	document, err := recordcodec.Encode("remote-image-plan", legacy)
	if err != nil {
		t.Fatal(err)
	}
	change, err := PreparePlan(plan)
	if err != nil || !bytes.Equal(document, change.Mutations[0].Value) {
		t.Fatalf("public write changed the record format: %v", err)
	}
	stored, err := ReadPlan(t.Context(), imageRecordReader{key: PlanKey(plan.TaskID), value: document}, plan.TaskID, 7)
	if err != nil || stored.Record != plan {
		t.Fatalf("public plan did not round trip: %#v, %v", stored, err)
	}
	if _, err := plan.GitWitness(plan.Image.ConfigDigest); err == nil {
		t.Fatal("public plan issued Git evidence")
	}
}

func TestGitWitnessIsBoundToFullPlanAndUsesSeparateStorage(t *testing.T) {
	plan := testGitPlan()
	if _, err := plan.GitWitness(testDigest("f")); err == nil {
		t.Fatal("different Docker image verified the plan")
	}
	witness, err := plan.GitWitness(plan.Image.ConfigDigest)
	if err != nil {
		t.Fatal(err)
	}
	change, err := PrepareGitWitness(witness, 0)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := ReadGitWitness(t.Context(), testPlanReader(t, change), witness.HostID, witness.Image, 7)
	if err != nil || stored.Record != witness || !stored.Record.MatchesPlan(plan) {
		t.Fatalf("Git witness did not confirm its plan: %#v, %v", stored, err)
	}
	if _, err := ReadWitness(t.Context(), nil, witness.HostID, witness.Image, 0); err == nil ||
		GitWitnessKey(witness.HostID, witness.Image) == WitnessKey(witness.HostID, witness.Image) {
		t.Fatal("Git image was treated as a public witness")
	}
	plan.Git.Blobs[1].Size++
	if stored.Record.MatchesPlan(plan) {
		t.Fatal("witness matched a plan with different descriptors")
	}
	plan.Git.Blobs[1].Size--
	plan.Git.ServingReleaseID = ids.New(ids.KindDeployment)
	if stored.Record.MatchesPlan(plan) {
		t.Fatal("witness matched a plan with a different serving Release")
	}
}

func testGitPlan() Plan {
	service, request := ids.New(ids.KindService), ids.New(ids.KindOperation)
	plan := Plan{
		TaskID: ids.New(ids.KindTask),
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent),
			Generation: 1,
		},
		Image: imagefetch.Plan{
			Repository:     imagefetch.RegistryAuthority + "/gitdelivery/" + strings.ToLower(service+"/"+request),
			ManifestDigest: testDigest("a"), ConfigDigest: testDigest("b"), Architecture: "amd64",
		},
		Git: &GitAuthority{
			Scope: workexecution.Scope{
				TenantID: ids.New(ids.KindTenant), ProjectID: ids.New(ids.KindProject),
				EnvironmentID: ids.New(ids.KindEnvironment),
			},
			ServiceID: service, RequestID: request, ServingReleaseID: ids.New(ids.KindDeployment), ManifestSize: 432,
			Blobs: []GitBlob{{Digest: testDigest("b"), Size: 10}, {Digest: testDigest("c"), Size: 20}},
		},
	}
	plan.Image.Requested = plan.Image.Reference()
	return plan
}

func testDigest(char string) string { return "sha256:" + strings.Repeat(char, 64) }

type imageRecordReader struct {
	key   string
	value []byte
}

func testPlanReader(t *testing.T, change workqueue.Change) imageRecordReader {
	t.Helper()
	if len(change.Mutations) != 1 {
		t.Fatalf("expected one immutable record, found %d", len(change.Mutations))
	}
	return imageRecordReader{key: change.Mutations[0].Key, value: change.Mutations[0].Value}
}

func (reader imageRecordReader) GetMany(
	_ context.Context, request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for i, key := range request.Keys {
		if key == reader.key {
			values[i] = &keyvalue.KeyValue{Key: key, ModRevision: 5, Value: bytes.Clone(reader.value)}
		}
	}
	return &keyvalue.GetManyResult{ReadRevision: 7, Values: values}, nil
}
