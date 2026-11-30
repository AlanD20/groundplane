package releaseoperation

import (
	"bytes"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/acceptedactions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/imageoperations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitGroupFetchAuthority(t *testing.T) {
	// GRP-02: a staged digest is eligible only with a successful native Fetch
	// for the exact input, application scope, and targeted Host.
	ctx := t.Context()
	store := &directPublicationStore{revision: 1, values: make(map[string]*keyvalue.KeyValue)}
	tasks, err := etcd.NewTaskRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := etcd.NewReleaseLedger(store, tasks)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{queue: queue, ledger: ledger}
	input := gitGroupTestInput()
	member := input.Members[0]
	finished := time.Now().UTC()
	plan := imagefetch.Plan{
		Requested: member.Image, Repository: strings.SplitN(member.Image, "@", 2)[0],
		ManifestDigest: "sha256:" + strings.Repeat("a", 64), ConfigDigest: member.ConfigDigest, Architecture: "amd64",
	}
	imageInput := imageoperations.Input{
		TaskID: member.FetchTaskID, PlanID: ids.New(ids.KindPlan), WorkItemID: ids.New(ids.KindWorkItem),
		OperationID: ids.New(
			ids.KindOperation,
		), CreatedAt: finished.Add(-time.Minute), Action: workexecution.ActionFetch,
		Placement: workexecution.Placement{HostID: input.HostID, Executor: workexecution.Agent}, Fetch: &plan,
	}
	imageRecord := imageoperations.Record{
		Input:      imageInput,
		Phase:      imageoperations.Finished,
		AttemptID:  ids.New(ids.KindAttempt),
		ImageID:    member.ConfigDigest,
		Outcome:    workexecution.Succeeded,
		UpdatedAt:  finished,
		FinishedAt: &finished,
	}
	encoded, err := imageoperations.Encode(imageRecord)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, imageoperations.Key(member.FetchTaskID), encoded); err != nil {
		t.Fatal(err)
	}
	reference, err := imageInput.Reference()
	if err != nil {
		t.Fatal(err)
	}
	retained := finished.Add(workexecution.TaskHistoryRetention)
	fetch := workexecution.Task{ID: member.FetchTaskID, Scope: input.Scope, Actor: workexecution.OperatorActor,
		Action: workexecution.ActionFetch, TargetID: input.HostID, TargetName: member.Image,
		Intent: reference, AcceptedIntent: &reference, CreatedAt: imageInput.CreatedAt, UpdatedAt: finished,
		Deadline: finished.Add(time.Hour), ExpectedItems: 1, Progress: workexecution.Progress{Succeeded: 1},
		PublicationComplete: true, Outcome: workexecution.Succeeded, FinishedAt: &finished, RetainUntil: &retained}
	encoded, err = workqueue.EncodeTask(fetch)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, workqueue.TaskKey(fetch.ID), encoded); err != nil {
		t.Fatal(err)
	}
	guard, err := service.readGitGroupFetch(ctx, input, member, store.revision)
	if err != nil || guard.Key != workqueue.TaskKey(fetch.ID) || guard.ModRevision <= 0 || guard.Prefix {
		t.Fatalf("exact settled Fetch authority = %v, %v", guard, err)
	}
	wrongImage := member
	wrongImage.ConfigDigest = "sha256:" + strings.Repeat("c", 64)
	if _, err := service.readGitGroupFetch(ctx, input, wrongImage, store.revision); !errors.Is(
		err,
		staleGitGroupFetch(),
	) {
		t.Fatalf("substituted image configuration = %v", err)
	}
	wrongHost := input
	wrongHost.HostID = ids.New(ids.KindHost)
	if _, err := service.readGitGroupFetch(ctx, wrongHost, member, store.revision); !errors.Is(
		err,
		staleGitGroupFetch(),
	) {
		t.Fatalf("substituted Host = %v", err)
	}
}

func TestGitGroupReceiptRetainsOrderedProtectedAuthority(t *testing.T) {
	// GRP-05: a lost reply may recover the exact native Task, but a changed
	// digest or member order cannot replay it or release its activation fence.
	ctx := t.Context()
	store := &directPublicationStore{revision: 1, values: make(map[string]*keyvalue.KeyValue)}
	protector, err := secretvalue.NewProtector(releaseOperationTestCipher{}, releaseOperationTestCipher{})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := requestidempotency.NewCoordinator(protector)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := etcd.NewIdempotencyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	payloadRepository, err := acceptedactions.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := acceptedaction.NewPayloads(payloadRepository, protector)
	if err != nil {
		t.Fatal(err)
	}
	submitter, err := acceptedaction.NewSubmitter(payloads, queue, replay, coordinator)
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{coordinator: coordinator, idempotency: replay, acceptedActions: submitter, now: time.Now}
	input := gitGroupTestInput()
	response, absent, err := service.ReadDeployReleaseGroupForGitReceipt(ctx, input)
	if err != nil || response != nil || absent.Key == "" {
		t.Fatalf("unsubmitted exact request receipt = %v, %v", response, err)
	}
	locator, protected, durable, _, err := service.begin(ctx, input.Scope.EnvironmentID, http.MethodPost,
		gitGroupDeployRoute, input.GroupID, "git.group.deploy."+input.RequestID, gitGroupDeployBody(input))
	if err != nil {
		t.Fatal(err)
	}
	defer protected.Destroy()
	defer clear(durable.Ciphertext)
	service.timeout = time.Hour
	accepted, err := publishReleaseRequest(ctx, service, input.Scope, input.GroupID, "group",
		workexecution.ActionDeploy, "group-git-deploy", nil, input, locator, durable, protected, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, _, err = service.ReadDeployReleaseGroupForGitReceipt(ctx, input)
	if err != nil || response == nil || response.Status != accepted.Status ||
		!bytes.Equal(response.Body, accepted.Body) {
		t.Fatalf("exact request receipt = %v, %v", response, err)
	}
	result, err := store.Transact(ctx, []keyvalue.Condition{absent}, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: "/test/late-fence-release", Value: []byte("unexpected"),
	}})
	if err != nil || result.Succeeded {
		t.Fatalf("stale absence could release the Group activation fence: %v", err)
	}
	input.Members[0], input.Members[1] = input.Members[1], input.Members[0]
	if response, _, err := service.ReadDeployReleaseGroupForGitReceipt(ctx, input); err == nil || response != nil {
		t.Fatalf("reordered group recovered another intent's receipt: %v, %v", response, err)
	}
}

func gitGroupTestInput() GitGroupDeployInput {
	input := GitGroupDeployInput{
		Scope: workexecution.Scope{TenantID: ids.New(ids.KindTenant), ProjectID: ids.New(ids.KindProject),
			EnvironmentID: ids.New(ids.KindEnvironment)},
		RequestID: ids.New(ids.KindOperation), GroupID: ids.New(ids.KindReleaseGroup), HostID: ids.New(ids.KindHost),
		GroupRevision: 2, DesiredRevision: 3,
	}
	for range 2 {
		serviceID, requestID := ids.New(ids.KindService), ids.New(ids.KindOperation)
		input.Members = append(input.Members, GitGroupDeployMember{ServiceID: serviceID,
			Image: imagefetch.RegistryAuthority + "/gitdelivery/" + strings.ToLower(
				serviceID+"/"+requestID,
			) + "@sha256:" + strings.Repeat(
				"a",
				64,
			),
			FetchTaskID: ids.New(ids.KindTask), ConfigDigest: "sha256:" + strings.Repeat("b", 64)})
	}
	return input
}
