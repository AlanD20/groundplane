package gitreleasebridge

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RUN-13 requires native ownership and a scoped digest witness before advancing.
func TestManagedGitFetchCompletionRequiresItsOwnWitness(t *testing.T) {
	input, plan := managedGitFixture()
	finished := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	snapshot := workqueue.TaskSnapshot{
		Task: workexecution.Task{
			ID: plan.TaskID, Scope: plan.Git.Scope, TargetID: plan.Executor.HostID,
			Outcome: workexecution.Succeeded, FinishedAt: &finished, PublicationComplete: true,
			ExpectedItems: 1, Progress: workexecution.Progress{Succeeded: 1},
		},
		Revision: 8,
	}
	const readRevision = 10
	store := managedGitReadFixture{revision: readRevision, entries: make(map[string]keyvalue.KeyValue)}
	bridge := Service{store: &store}
	planChange, err := remoteimages.PreparePlan(plan)
	if err != nil {
		t.Fatal(err)
	}
	store.put(planChange, 5)
	if _, err := bridge.managedGitWitness(t.Context(), input, snapshot, readRevision, plan.Image.Requested); err == nil {
		t.Fatal("Task success without a Fetch witness was accepted")
	}
	other := plan
	other.TaskID = "task_01ARZ3NDEKTSV4RRFFQ69G5FAX"
	storeWitness := func(plan remoteimages.Plan, revision int64) {
		t.Helper()
		witness, err := plan.GitWitness(plan.Image.ConfigDigest)
		if err != nil {
			t.Fatal(err)
		}
		change, err := remoteimages.PrepareGitWitness(witness, 0)
		if err != nil {
			t.Fatal(err)
		}
		store.put(change, revision)
	}
	storeWitness(other, 7)
	if _, err := bridge.managedGitWitness(t.Context(), input, snapshot, readRevision, plan.Image.Requested); err == nil {
		t.Fatal("witness from another Task for the same image and Host was accepted")
	}
	storeWitness(plan, 9)
	if _, err := bridge.managedGitWitness(t.Context(), input, snapshot, readRevision, plan.Image.Requested); err == nil {
		t.Fatal("a witness newer than the settled Task was accepted")
	}
	storeWitness(plan, 7)
	result, err := bridge.managedGitWitness(t.Context(), input, snapshot, readRevision, plan.Image.Requested)
	if err != nil || result.Record.Executor != plan.Executor || result.Record.LocalImageID != plan.Image.ConfigDigest {
		t.Fatalf("exact witness was not recognized: %v", err)
	}
}

// RUN-13 keeps a remote build off the Controller's local Docker Engine even
// when the remote Fetch owner is absent.
func TestManagedGitFetchUnavailableDoesNotUseLocalFetchOrReceipt(t *testing.T) {
	input, plan := managedGitFixture()
	bridge := Service{}
	fetch := gitdelivery.FetchInput{
		Target: input.Target, Placement: input.Placement, ImageRepository: input.ImageRepository, Digest: input.Digest,
		RequestID: input.RequestID, Authority: []keyvalue.Condition{{Key: remoteimages.PlanKey(plan.TaskID)}},
	}
	if taskID, err := bridge.Fetch(t.Context(), fetch); taskID != "" || !errors.Is(err, managedGitUnavailable()) {
		t.Fatalf("unconfigured bridge tried to admit work: %q, %v", taskID, err)
	}
	if taskID, absent, err := bridge.FetchReceipt(t.Context(), fetch); taskID != "" || absent.Key != "" ||
		!errors.Is(err, errs.New(errs.KindStateConflict, "")) {
		t.Fatalf("unconfigured bridge tried to inspect local receipts: %q, %v", taskID, err)
	}
}

func managedGitFixture() (gitdelivery.TaskInput, remoteimages.Plan) {
	target := gitdelivery.Target{
		TenantID:      "tnt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ProjectID:     "prj_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		EnvironmentID: "env_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ServiceID:     "svc_01ARZ3NDEKTSV4RRFFQ69G5FAV",
	}
	const requestID = "op_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	placement := gitdelivery.Placement{
		HostID: "host_01ARZ3NDEKTSV4RRFFQ69G5FAV", ServingReleaseID: "dep_01ARZ3NDEKTSV4RRFFQ69G5FAV", Remote: true,
	}
	digest := "sha256:" + strings.Repeat("a", 64)
	config := "sha256:" + strings.Repeat("b", 64)
	repository := gitdelivery.ImageRepository(target, requestID)
	plan := remoteimages.Plan{
		TaskID: "task_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: placement.HostID, AgentID: "agt_01ARZ3NDEKTSV4RRFFQ69G5FAV", Generation: 1,
		},
		Image: imagefetch.Plan{
			Requested: repository + "@" + digest, Repository: repository, ManifestDigest: digest,
			ConfigDigest: config, Architecture: "amd64",
		},
		Git: &remoteimages.GitAuthority{
			Scope: targetScope(target), ServiceID: target.ServiceID, RequestID: requestID,
			ServingReleaseID: placement.ServingReleaseID, ManifestSize: 128,
			Blobs: []remoteimages.GitBlob{{Digest: config, Size: 512}},
		},
	}
	return gitdelivery.TaskInput{
		Kind: gitdelivery.TaskFetch, TaskID: plan.TaskID, Target: target, Placement: placement,
		ImageRepository: repository, Digest: digest, RequestID: requestID,
	}, plan
}

type managedGitReadFixture struct {
	revision int64
	entries  map[string]keyvalue.KeyValue
}

func (store *managedGitReadFixture) put(change workqueue.Change, revision int64) {
	for _, mutation := range change.Mutations {
		store.entries[mutation.Key] = keyvalue.KeyValue{Key: mutation.Key, Value: mutation.Value, ModRevision: revision}
	}
}

func (store *managedGitReadFixture) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if request.Revision != store.revision {
		return nil, errs.New(errs.KindInternal, "unexpected fixture revision")
	}
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		if entry, found := store.entries[key]; found {
			entry.Value = append([]byte(nil), entry.Value...)
			values[index] = &entry
		}
	}
	return &keyvalue.GetManyResult{ReadRevision: store.revision, Values: values}, nil
}
