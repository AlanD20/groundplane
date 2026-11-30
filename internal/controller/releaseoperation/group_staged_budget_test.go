package releaseoperation

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/controller/taskplanning"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/core"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	groupdomain "github.com/AlanD20/groundplane/internal/core/releasegroup"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/acceptedactions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprovision"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkwork"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasegroup"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasegroups"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	composetypes "github.com/compose-spec/compose-go/v2/types"
	"google.golang.org/protobuf/proto"
)

func TestMaximumGitGroupClosesBarrierOnlyAfterExactPredecessors(t *testing.T) {
	for _, change := range []string{"unchanged", "last tombstone", "shared epoch"} {
		t.Run(change, func(t *testing.T) {
			memberCount := groupdomain.MaximumMembers
			if change != "unchanged" {
				// Five members cross the four-member staging batch boundary.
				memberCount = 5
			}
			store, queue, publications, task, lastService := prepareGitGroupBudgetFixture(t, memberCount)
			ctx := t.Context()
			for step := range 40 {
				snapshot, _, err := queue.ReadTask(ctx, task.ID, 0)
				if err != nil {
					t.Fatal(err)
				}
				if snapshot.Task.PublicationComplete {
					if snapshot.Task.ExpectedItems < uint32(2*memberCount) {
						t.Fatal("the full maximum-member graph was never published")
					}
					if change == "unchanged" && snapshot.Task.Stop != nil || change != "unchanged" &&
						(snapshot.Task.Stop == nil || snapshot.Task.Stop.Outcome != workexecution.Superseded) {
						t.Fatalf("unexpected stop after preparation: %#v", snapshot.Task.Stop)
					}
					return
				}
				if step == 1 {
					key := hierarchy.EnvironmentMutationEpochKey(task.Scope.EnvironmentID)
					switch change {
					case "last tombstone":
						putGroupBudgetFixtureValue(
							t,
							store,
							deletions.TombstoneKey("service", lastService),
							[]byte("deleting"),
						)
					case "shared epoch":
						putGroupBudgetFixtureValue(t, store, key, store.values[key].Value)
					}
				}
				progressed, err := publications.Advance(ctx, task.ID, time.Now().UTC())
				if err != nil {
					t.Fatalf("native Group publication step %d = %t, %v", step, progressed, err)
				}
				if !progressed {
					after, _, err := queue.ReadTask(ctx, task.ID, 0)
					if err != nil || after.Revision <= snapshot.Revision {
						t.Fatalf("native Group publication step %d left Task unchanged: %v", step, err)
					}
				}
			}
			t.Fatal("native Group never completed its bounded graph publication")
		})
	}
}

type groupBudgetStore struct{ *directPublicationStore }

func (store groupBudgetStore) Transact(ctx context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	budget, err := store.MeasureTransaction(ctx, conditions, mutations)
	if err != nil || !budget.Fits() {
		return keyvalue.TransactionResult{}, fmt.Errorf("Group transaction budget %+v, %v", budget, err)
	}
	return store.directPublicationStore.Transact(ctx, conditions, mutations)
}

func prepareGitGroupBudgetFixture(t *testing.T, memberCount int) (groupBudgetStore, *workqueue.Repository,
	*workdispatch.Publications, workexecution.Task, string,
) {
	t.Helper()
	ctx := imagefence.WithScope(t.Context())
	store := groupBudgetStore{&directPublicationStore{values: make(map[string]*keyvalue.KeyValue)}}
	owner, err := etcd.NewHierarchyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := owner.CreateTenant(
		ctx,
		hierarchy.TenantRecord{ID: ids.New(ids.KindTenant), Slug: "tenant", Name: "Tenant"},
	)
	if err != nil {
		t.Fatal(err)
	}
	project, err := owner.CreateProject(
		ctx,
		hierarchy.ProjectRecord{ID: ids.New(ids.KindProject), TenantID: tenant.Record.ID,
			Slug: "project", Name: "Project", Kind: hierarchy.ProjectKindTenant},
	)
	if err != nil {
		t.Fatal(err)
	}
	input := gitGroupTestInput()
	input.Scope.TenantID, input.Scope.ProjectID = tenant.Record.ID, project.Record.ID
	volumeDir := "/var/lib/groundplane/vol/" + input.Scope.TenantID + "/" + input.Scope.ProjectID + "/" + input.Scope.EnvironmentID
	at := time.Now().UTC()
	const timeout = 24 * time.Hour
	environment, err := owner.CreateEnvironment(ctx, hierarchy.EnvironmentRecord{
		ID: input.Scope.EnvironmentID, ProjectID: input.Scope.ProjectID, Name: "proof", NetworkPool: "10.96.0.0/16",
		VolumeDir: volumeDir, ProvisioningState: hierarchy.EnvironmentProvisioningReady, CreateTaskID: ids.New(ids.KindTask), CreatedAt: at,
	})
	if err != nil {
		t.Fatal(err)
	}
	bound, err := hostbindings.PrepareLocalEnrollment(ctx, store, ids.New(ids.KindAgent))
	if err != nil {
		t.Fatal(err)
	}
	if result, err := store.Transact(ctx, bound.Conditions, bound.Mutations); err != nil || !result.Succeeded {
		t.Fatalf("local host enrollment: %v", err)
	}
	host, err := hostbindings.ReadLocal(ctx, store, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	input.HostID = host.Binding.HostID
	group, projection := gitGroupBudgetProjection(t, &input, volumeDir, memberCount)
	head, err := json.Marshal(struct {
		Schema   int    `json:"schema"`
		RecordID string `json:"record_id"`
	}{1, projection.RevisionID})
	if err != nil {
		t.Fatal(err)
	}
	input.DesiredRevision = putGroupBudgetFixtureValue(
		t,
		store,
		blueprints.EnvironmentBlueprintHeadKey(input.Scope.EnvironmentID),
		head,
	)
	input.GroupRevision = putGroupBudgetFixtureValue(
		t,
		store,
		releasegroups.ReleaseGroupRecordKey(group.ID),
		[]byte("immutable test group"),
	)
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := etcd.NewTaskRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := etcd.NewReleaseLedger(store, tasks)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := etcd.NewIdempotencyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	protector, err := secretvalue.NewProtector(releaseOperationTestCipher{}, releaseOperationTestCipher{})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := requestidempotency.NewCoordinator(protector)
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
	plans, err := taskplanning.NewTaskPlanResolver("/var/lib/groundplane/vol", nil)
	if err != nil {
		t.Fatal(err)
	}
	scripts, err := etcd.NewScriptRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	producer := &Service{ledger: ledger, plans: plans, queue: queue, scripts: scripts,
		preparation: &taskplanning.ScriptRunnerPreparationService{}, agents: publicationAgent{}, images: directPublicationImages{},
		coordinator: coordinator, acceptedActions: submitter, idempotency: replay, now: time.Now, timeout: timeout}
	locator, protected, durable, _, err := producer.begin(ctx, input.Scope.EnvironmentID, http.MethodPost,
		gitGroupDeployRoute, input.GroupID, "git.group.deploy."+input.RequestID, gitGroupDeployBody(input))
	if err != nil {
		t.Fatal(err)
	}
	defer protected.Destroy()
	defer clear(durable.Ciphertext)
	response, err := publishReleaseRequest(ctx, producer, input.Scope, input.GroupID, group.Name,
		workexecution.ActionDeploy, "group-git-deploy", nil, input, locator, durable, protected, nil)
	if err != nil || response.Status != http.StatusAccepted {
		t.Fatalf("Group acceptance: %v", err)
	}
	var accepted struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(response.Body, &accepted); err != nil {
		t.Fatal(err)
	}
	snapshot, rev, err := queue.ReadTask(ctx, accepted.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	epoch := store.values[hierarchy.EnvironmentMutationEpochKey(input.Scope.EnvironmentID)]
	scope := releasequeries.ReleasePlanningScope{
		ReadRevision: rev,
		Tenant:       tenant,
		Project:      project,
		Environment:  environment,
		Compose: keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection]{
			Record:       projection,
			Revision:     input.DesiredRevision,
			ReadRevision: rev,
		},
		EnvironmentEpochRevision: epoch.ModRevision,
		EnvironmentEpochValue:    epoch.Value,
	}
	candidates := make([]releaseCandidateInput, len(input.Members))
	for index, member := range input.Members {
		desired := projection.DesiredServices[index].Desired
		planning := releasequeries.ReleasePlanningService{Service: keyvalue.Versioned[services.ServiceRecord]{
			Record: services.ServiceRecord{
				EnvironmentID: input.Scope.EnvironmentID,
				Desired:       desired,
			}, Revision: input.DesiredRevision,
		}}
		candidate, err := producer.deployCandidate(
			ctx,
			scope,
			planning,
			"",
			"",
			domain.OnFailureLeaveActive,
			member.Image,
		)
		if err != nil {
			t.Fatal(err)
		}
		candidate.gitPredecessor = &GitPredecessor{HostID: input.HostID}
		candidate.gitGroupImageID = member.ConfigDigest
		candidates[index] = candidate
	}
	prepared, err := producer.prepareGroupWork(
		ctx,
		scope,
		releasegroup.Versioned{Group: group, Revision: input.GroupRevision,
			ReadRevision: rev},
		candidates,
		snapshot,
	)
	if err != nil {
		t.Fatal(err)
	}
	promotion, err := queue.PrepareAcceptedTaskPromotion(ctx, snapshot, prepared.Task, prepared.Graph, prepared.Initial,
		prepared.Staged, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if result, err := queue.Commit(ctx, promotion, prepared.Authority); err != nil || !result.Succeeded {
		t.Fatalf("%d-member native promotion: %v", memberCount, err)
	}
	networks, err := networkwork.NewInputRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	directories, err := environmentprovision.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := releasegroups.NewExecutionRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	publication, err := NewGraphPublication(ledger, queue, networks, directories, groups)
	if err != nil {
		t.Fatal(err)
	}
	publications, err := workdispatch.NewPublications(
		queue,
		[]workdispatch.PublicationRegistration{{Action: workexecution.ActionDeploy, Owner: publication}},
	)
	if err != nil {
		t.Fatal(err)
	}
	return store, queue, publications, prepared.Task, group.Order[len(group.Order)-1]
}

func putGroupBudgetFixtureValue(t *testing.T, store groupBudgetStore, key string, value []byte) int64 {
	t.Helper()
	revision, err := store.Put(t.Context(), key, value)
	if err != nil {
		t.Fatal(err)
	}
	return revision
}

func gitGroupBudgetProjection(
	t *testing.T,
	input *GitGroupDeployInput,
	volumeDir string,
	memberCount int,
) (groupdomain.Group,
	environmentprojection.EnvironmentComposeProjection,
) {
	t.Helper()
	input.Members = nil
	group := groupdomain.Group{
		ID:            input.GroupID,
		EnvironmentID: input.Scope.EnvironmentID,
		Name:          "maximum",
		OnFailure:     groupdomain.OnFailure(domain.OnFailureLeaveActive),
	}
	projection := environmentprojection.EnvironmentComposeProjection{EnvironmentID: input.Scope.EnvironmentID,
		RevisionID: ids.New(ids.KindTask), RenderGeneration: 1}
	project := &composetypes.Project{Services: make(composetypes.Services)}
	var identity composeidentity.Snapshot
	for index := range memberCount {
		name := fmt.Sprintf("member-%02d", index)
		id := ids.New(ids.KindService)
		image := "registry.groundplane.internal:5000/gitdelivery/" + strings.ToLower(
			id+"/"+ids.New(ids.KindOperation),
		) + "@sha256:" + strings.Repeat(
			"b",
			64,
		)
		input.Members = append(
			input.Members,
			GitGroupDeployMember{ServiceID: id, Image: image, FetchTaskID: ids.New(ids.KindTask),
				ConfigDigest: "sha256:" + strings.Repeat("a", 64)},
		)
		group.ServiceIDs = append(group.ServiceIDs, id)
		group.Order = append(group.Order, id)
		identity.Services = append(identity.Services, composeidentity.Resource{ID: id, Name: name})
		project.Services[name] = composetypes.ServiceConfig{Name: name, Image: "app:first"}
		projection.DesiredServices = append(
			projection.DesiredServices,
			services.EnvironmentServiceProjection{EnvironmentID: input.Scope.EnvironmentID,
				Desired: core.Service{
					ID:       id,
					Name:     name,
					Image:    "app:first",
					Strategy: core.StrategyRecreate,
					Replicas: 1,
				}},
		)
	}
	var err error
	projection.NormalizedCompose, err = composerender.MarshalNormalizedEnvironmentProject(project)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := composerender.RenderCompose(composerender.ComposeRenderInput{Project: project,
		ArtifactID: ids.New(ids.KindConfig), ProjectOwnerKind: composerender.ComposeProjectOwnerTenant,
		TenantID: input.Scope.TenantID, ProjectID: input.Scope.ProjectID, EnvironmentID: input.Scope.EnvironmentID,
		PlanID: ids.New(ids.KindPlan), RenderGeneration: 1, AuthorizedVolumeDir: volumeDir, Identities: identity})
	if err != nil {
		t.Fatal(err)
	}
	projection.ComposeArtifact, err = proto.Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	return group, projection
}
