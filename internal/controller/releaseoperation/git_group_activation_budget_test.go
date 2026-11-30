package releaseoperation

import (
	"context"
	"encoding/json"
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
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/acceptedactions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestMaximumGitGroupAcceptanceKeepsStageAndFetchGuards(t *testing.T) {
	ctx := t.Context()
	store := &groupActivationBudgetStore{directPublicationStore: &directPublicationStore{revision: 2,
		values: make(map[string]*keyvalue.KeyValue)}}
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
	service := &Service{coordinator: coordinator, idempotency: replay, acceptedActions: submitter, now: time.Now,
		timeout: time.Hour}
	input := gitGroupTestInput()
	input.Members = nil
	guards := make([]keyvalue.Condition, 0, 11+2*release.MaximumGroupMembers)
	// One sealed row, seven shared coordinator guards, three native Host
	// guards, and distinct stage/Fetch Task guards for every member.
	for index := range 11 {
		key := "/v1/test-native-group-shared/" + string(rune('a'+index))
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: store.revision})
	}
	for range release.MaximumGroupMembers {
		serviceID, runID, taskID := ids.New(ids.KindService), ids.New(ids.KindOperation), ids.New(ids.KindTask)
		digest := "sha256:" + strings.Repeat("a", 64)
		image := imagefetch.RegistryAuthority + "/gitdelivery/" + strings.ToLower(serviceID+"/"+runID) + "@" + digest
		input.Members = append(input.Members, GitGroupDeployMember{ServiceID: serviceID, Image: image,
			FetchTaskID: taskID, ConfigDigest: digest, ServingReleaseID: ids.New(ids.KindDeployment)})
		guards = append(
			guards,
			keyvalue.Condition{
				Key:         "/v1/git-delivery/group-fetch-stages/" + input.RequestID + "/" + runID,
				ModRevision: store.revision,
			},
			keyvalue.Condition{Key: workqueue.TaskKey(taskID), ModRevision: store.revision},
		)
	}
	for _, guard := range guards {
		store.values[guard.Key] = &keyvalue.KeyValue{
			Key:         guard.Key,
			ModRevision: guard.ModRevision,
			Value:       []byte("fixture"),
		}
	}
	locator, protected, durable, _, err := service.begin(ctx, input.Scope.EnvironmentID, http.MethodPost,
		gitGroupDeployRoute, input.GroupID, "git.group.deploy."+input.RequestID, gitGroupDeployBody(input))
	if err != nil {
		t.Fatal(err)
	}
	defer protected.Destroy()
	defer clear(durable.Ciphertext)
	response, err := publishReleaseRequest(
		ctx,
		service,
		input.Scope,
		input.GroupID,
		"group",
		workexecution.ActionDeploy,
		"group-git-deploy",
		nil,
		input,
		locator,
		durable,
		protected,
		input.retainTask,
		guards...)
	if err != nil {
		t.Fatal(err)
	}
	if !store.budget.Fits() || store.budget.Operations != keyvalue.MaximumOperations {
		t.Fatalf("native Task acceptance budget = %+v", store.budget)
	}
	var accepted api.TaskAccepted
	if err := json.Unmarshal(response.Body, &accepted); err != nil {
		t.Fatal(err)
	}
	task, _, err := queue.ReadTask(ctx, accepted.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	release, err := workqueue.PrepareGitGroupTaskRetentionRelease(ctx, store, accepted.TaskID, input.RequestID,
		keyvalue.Condition{Key: workqueue.TaskKey(accepted.TaskID), ModRevision: task.Revision})
	if err != nil || len(release.Conditions) != 2 || release.Conditions[1].ModRevision != task.Revision {
		t.Fatalf("native Task and pin did not commit in the same acceptance: %+v, %v", release, err)
	}
	t.Logf("native Task acceptance budget = %d operations, %d bytes", store.budget.Operations, store.budget.Bytes)
}

type groupActivationBudgetStore struct {
	*directPublicationStore
	budget keyvalue.TransactionBudget
}

func (store *groupActivationBudgetStore) Transact(ctx context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	budget, err := etcd.MeasureTransactionBudget(ctx, "/groundplane/", conditions, mutations)
	if err != nil {
		return keyvalue.TransactionResult{}, err
	}
	store.budget = budget
	return store.directPublicationStore.Transact(ctx, conditions, mutations)
}
