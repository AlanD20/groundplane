package softwareactivation

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/infra/consolerelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/controllersoftware"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	activation "github.com/AlanD20/groundplane/internal/infra/etcd/softwareactivation"
	preparationrecord "github.com/AlanD20/groundplane/internal/infra/etcd/softwarepreparation"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	preparation "github.com/AlanD20/groundplane/internal/infra/softwarepreparation"
)

func TestPairedConsoleTrialRequiresExactNativeAndStagingEvidence(t *testing.T) {
	for _, mode := range []string{"starting", "healthy with Controller settled", "different predecessor", "missing staging proof"} {
		t.Run(mode, func(t *testing.T) {
			store, expected, artifact, stageKey := pairedTrialFixture(t, mode == "healthy with Controller settled")
			if mode == "different predecessor" {
				expected.PreviousController = upgrade.Hash([]byte("different predecessor"))
			}
			if mode == "missing staging proof" {
				delete(store.values, stageKey)
			}
			queue, err := workqueue.NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			records, err := activation.NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			controller, err := controllersoftware.New(store)
			if err != nil {
				t.Fatal(err)
			}
			service := &Service{queue: queue, records: records, controllerRecords: controller}
			got, paired, err := service.PairedConsoleTrial(t.Context(), expected)
			if mode == "starting" || mode == "healthy with Controller settled" {
				if err != nil || !paired || got != artifact {
					t.Fatalf("paired trial resolved %v, %v, %v", got, paired, err)
				}
			} else if err == nil || paired {
				t.Fatalf("contradictory evidence produced paired=%v, err=%v", paired, err)
			}
		})
	}
}

func pairedTrialFixture(
	t *testing.T, settled bool,
) (*pairedTrialStore, upgrade.Journal, consolerelease.Artifact, string) {
	t.Helper()
	at := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	store := &pairedTrialStore{consoleParentStore{revision: 21, values: make(map[string]keyvalue.KeyValue)}}
	put := func(key string, value []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		store.values[key] = keyvalue.KeyValue{Key: key, Value: value, ModRevision: 21}
	}
	encode := func(key, kind string, value any) {
		t.Helper()
		raw, err := recordcodec.Encode(kind, value)
		put(key, raw, err)
	}
	platform := preparation.HostPlatform()
	source := preparation.ResolvedSource{Selection: preparation.SelectionAll,
		SourceKind: preparation.SourceRef, OriginalRef: "main", Platform: platform,
		ResolvedSHA: strings.Repeat("a", 40), CommitTime: at}
	digest := string(upgrade.Hash([]byte("prepared component")))
	image := func(repository string) preparation.Artifact {
		return preparation.Artifact{Reference: imagefetch.RegistryAuthority + "/" + repository + "@" + digest,
			ManifestDigest: digest, ConfigDigest: digest, Platform: platform}
	}
	artifact := consoleTestArtifact("console/ref/"+source.ResolvedSHA, "a", digest)
	binary := upgrade.Hash([]byte("controller candidate"))
	prepared := preparation.Result{Source: source,
		Controller: &preparation.ControllerResult{Artifact: image("groundplane-controller-bundle"),
			BinarySHA256: string(binary), MetadataSHA256: digest, CLISHA256: digest, APISHA256: digest},
		Agent:   &preparation.AgentResult{Artifact: image("groundplane-agent")},
		Console: &preparation.ConsoleResult{Artifact: artifact}}
	input := activation.Input{
		OperationID:        ids.New(ids.KindOperation),
		PreviousController: upgrade.Hash([]byte("previous")),
		Agent: &upgrade.AgentPredecessor{ID: ids.New(ids.KindAgent), Generation: 1,
			Image: imagefetch.RegistryAuthority + "/groundplane-agent@" + string(
				upgrade.Hash([]byte("previous image")),
			)},
		StagingAgentImage: prepared.Agent.Artifact.Reference,
		Preparation: preparationrecord.Record{TaskID: ids.New(ids.KindTask), OperationID: ids.New(ids.KindOperation),
			InputSHA256: strings.Repeat("a", 64), Source: source, CreatedAt: at, UpdatedAt: at,
			Progress: preparation.Progress{Phase: preparation.PhaseVerified, Result: prepared}},
	}
	_, inputHash, err := activation.EncodeInput(input)
	if err != nil {
		t.Fatal(err)
	}
	record, err := activation.NewRecord(ids.New(ids.KindTask), inputHash, input, at)
	if err != nil {
		t.Fatal(err)
	}
	release := upgrade.Release{Manifest: upgrade.Manifest{Schema: upgrade.ManifestSchema, ControllerSHA256: binary,
		ControllerVersion: "0.0.2", AgentImage: input.StagingAgentImage, StorageEpoch: upgrade.StorageEpoch,
		ChannelSchema: 1}}
	manifest, err := json.Marshal(release.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := jcs.Canonicalize(manifest)
	if err != nil {
		t.Fatal(err)
	}
	release.Release = upgrade.Hash(canonical)
	record.Progress = activation.Progress{Phase: activation.PhaseStaged, StagedController: &release,
		AgentStaged: true, ConsoleStaged: true}
	task, graph, err := record.Graph()
	if err != nil {
		t.Fatal(err)
	}
	task.CreatedAt = at.Add(-time.Minute)
	task.Deadline = task.CreatedAt.Add(acceptedaction.QueueTimeout)
	stage, controller := &graph[0], &graph[1]
	controllerCapture := controllersoftware.Capture{TaskID: task.ID, WorkItemID: controller.ID, CreatedAt: at,
		PlanID: ids.DeriveAt(ids.KindPlan, at, controller.ID, "controller-activation"),
		Input: upgrade.Input{Release: release.Release, Manifest: release.Manifest,
			PreviousController: input.PreviousController, Agent: input.Agent}}
	controllerInput, err := controllerCapture.Reference()
	if err != nil {
		t.Fatal(err)
	}
	controller.Input, controller.Wait = &controllerInput, nil
	begin, end := at.Add(time.Minute), at.Add(2*time.Minute)
	newAttempt := func(item *workexecution.Item) workexecution.Attempt {
		item.AttemptNumber = 1
		return workexecution.Attempt{ID: ids.New(ids.KindAttempt), TaskID: task.ID, WorkItemID: item.ID, Number: 1,
			Executor: workexecution.Identity{
				Executor:   workexecution.Controller,
				Generation: 1,
			}, Direction: workexecution.Forward,
			Input: *item.Input, AssignedAt: begin, Deadline: at.Add(5 * time.Minute), StartedAt: &begin}
	}
	stageAttempt, controllerAttempt := newAttempt(stage), newAttempt(controller)
	expected, err := controllerCapture.Journal(controllerAttempt.AssignedAt, controllerAttempt.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	expected.Phase, expected.TrialBootID = upgrade.PhaseStarting, "11111111-1111-4111-8111-111111111111"
	consoleStaged := true
	stageReceipt := activation.StagingReceipt{TaskID: task.ID, WorkItemID: stage.ID,
		AttemptID: stageAttempt.ID, Input: stageAttempt.Input, At: end, Result: activation.StagingResult{
			Controller: &release, Agent: true, Console: &consoleStaged, Settled: true}}
	_, completion, err := activation.PrepareStagingResult(
		keyvalue.Versioned[activation.Record]{Record: record, Revision: 21},
		keyvalue.Versioned[activation.StagingReceipt]{Record: stageReceipt, Revision: 21},
		stageAttempt,
	)
	if err != nil {
		t.Fatal(err)
	}
	settle := func(item *workexecution.Item, attempt *workexecution.Attempt, evidence workexecution.Input) {
		item.Phase, item.Outcome, item.Result, item.UpdatedAt = workexecution.Settled, workexecution.Succeeded, &evidence, end
		attempt.FinishedAt, attempt.Outcome, attempt.Result = &end, item.Outcome, item.Result
	}
	settle(stage, &stageAttempt, completion.Evidence)
	task.PublicationComplete = true
	task.Progress = workexecution.Progress{Succeeded: 1, Running: 1, Waiting: 1}
	controller.Phase, controller.ActiveAttemptID, controller.UpdatedAt = workexecution.Running, controllerAttempt.ID, begin
	if settled {
		expected.Phase = upgrade.PhaseHealthy
		receipt := controllersoftware.Receipt{
			TaskID: task.ID, WorkItemID: controller.ID, AttemptID: controllerAttempt.ID, Input: controllerInput,
			OriginAssignedAt: expected.StartedAt, OriginDeadline: expected.Deadline, At: end,
			Result: upgrade.ExecutionResult{Outcome: workexecution.Succeeded, Settled: true, Journal: &expected},
		}
		_, completion, err := controllersoftware.PrepareResult(
			keyvalue.Versioned[controllersoftware.Capture]{Record: controllerCapture, Revision: 21},
			keyvalue.Versioned[controllersoftware.Receipt]{Record: receipt, Revision: 21},
			controllerAttempt,
		)
		if err != nil {
			t.Fatal(err)
		}
		settle(controller, &controllerAttempt, completion.Evidence)
		controller.ActiveAttemptID = ""
		task.Progress.Succeeded, task.Progress.Running = 2, 0
		encode(controllersoftware.ResultKey(controllerAttempt.ID), "controller_software_result", receipt)
	} else {
		for _, claim := range controller.Claims {
			encode(workqueue.ClaimKey(claim), "execution_claim", workqueue.ClaimOwner{TaskID: task.ID, WorkItemID: controller.ID})
		}
	}
	task.UpdatedAt = end
	for _, item := range graph {
		raw, err := workqueue.EncodeItem(item)
		put(workqueue.ItemKey(item.ID), raw, err)
		encode(workqueue.TaskItemKey(task.ID, item.ID), "execution_owner", workqueue.ClaimOwner{
			TaskID: task.ID, WorkItemID: item.ID})
	}
	for _, attempt := range []workexecution.Attempt{stageAttempt, controllerAttempt} {
		raw, err := workqueue.EncodeAttempt(attempt)
		put(workqueue.AttemptKey(attempt.ID), raw, err)
		encode(workqueue.AttemptIndexKey(attempt.WorkItemID, 1), "execution_slot", workqueue.Slot{
			TaskID: task.ID, WorkItemID: attempt.WorkItemID, AttemptID: attempt.ID})
	}
	raw, err := workqueue.EncodeTask(task)
	put(workqueue.TaskKey(task.ID), raw, err)
	raw, err = activation.Encode(record)
	put(activation.Key(task.ID), raw, err)
	raw, err = controllersoftware.EncodeCapture(controllerCapture)
	put(controllersoftware.InputKey(controller.ID), raw, err)
	stageKey := activation.StagingResultKey(stageAttempt.ID)
	encode(stageKey, "software_staging_result", stageReceipt)
	return store, expected, artifact, stageKey
}

type pairedTrialStore struct{ consoleParentStore }

func (store *pairedTrialStore) GetMany(
	ctx context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if request.Revision == 0 && len(request.Keys) == 1 && strings.HasPrefix(request.Keys[0], "/v1/execution/tasks/") {
		request.Revision = store.revision
	}
	return store.consoleParentStore.GetMany(ctx, request)
}

func (store *pairedTrialStore) Range(_ context.Context, request keyvalue.RangeRequest) (*keyvalue.RangeResult, error) {
	if request.Revision != store.revision {
		return nil, errors.New("unexpected Console trial snapshot")
	}
	result := &keyvalue.RangeResult{ReadRevision: store.revision, ResponseRevision: store.revision}
	for key, value := range store.values {
		if strings.HasPrefix(key, request.Prefix) {
			result.Values = append(result.Values, value)
		}
	}
	sort.Slice(result.Values, func(left, right int) bool { return result.Values[left].Key < result.Values[right].Key })
	return result, nil
}
