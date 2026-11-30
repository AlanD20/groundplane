package publicingress

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitRefreshPruneAdoptsNewTransportWithoutRewritingApplied(t *testing.T) {
	t.Run("forward", func(t *testing.T) { testGitRefreshPruneAdoptsNewTransport(t, false) })
	t.Run("read-only recovery after compaction", func(t *testing.T) { testGitRefreshPruneAdoptsNewTransport(t, true) })
}

func testGitRefreshPruneAdoptsNewTransport(t *testing.T, recovery bool) {
	t.Helper()
	ctx := t.Context()
	state, hold, pending := gitRefreshFixture(t)
	state.GitRefresh = &hold
	finished, restoration := gitRestoredFinishFixture(state, hold, true)
	state = gitRestoredFinishStagedState(t, state, pending, restoration)
	task := finished.Task.Task
	task.ExpectedItems++
	task.Progress.Running++
	plan := gitRefreshPrunePlan(t, state, hold)
	digest, err := plan.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest}
	item := workexecution.Item{
		ID: workexecution.GitRefreshPruneWorkID(
			task,
		), TaskID: task.ID, Operation: workexecution.PublicIngress, TargetID: state.HostID,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: state.HostID},
		Claims:    []workexecution.Claim{{HostID: state.HostID, ScopeID: state.HostID}},
		Input:     &ref, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		CreatedAt: task.CreatedAt, UpdatedAt: task.UpdatedAt, Deadline: task.Deadline,
	}
	executor := workexecution.Identity{
		Executor: workexecution.Agent, HostID: state.HostID, AgentID: ids.New(ids.KindAgent), Generation: 1,
	}
	if recovery {
		// An unrelated, never-started failure predates the actual effect owner.
		item.AttemptNumber, item.FirstFailureAttempt, item.FirstFailure = 1, 1, &ref
	}
	item, attempt, err := workexecution.Assign(item, executor, ids.New(ids.KindAttempt), workexecution.Forward,
		task.UpdatedAt, task.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	item, attempt, err = workexecution.Start(item, attempt, task.UpdatedAt)
	if err != nil {
		t.Fatal(err)
	}
	var forward workexecution.Attempt
	if recovery {
		forward = attempt
		uncertain, err := ingressexecution.ResultReference(
			forward,
			ingressexecution.Report{Result: ingressexecution.Uncertain},
		)
		if err != nil {
			t.Fatal(err)
		}
		forward.FinishedAt, forward.Outcome, forward.Result = &item.UpdatedAt, workexecution.Failed, &uncertain
		item.ActiveAttemptID, item.Phase, item.Outcome, item.Result = "", workexecution.Ready, workexecution.Failed, &uncertain
		item.Cleanup = workexecution.CleanupRequired
		item, attempt, err = workexecution.Assign(item, executor, ids.New(ids.KindAttempt), workexecution.Recovery,
			task.UpdatedAt, task.Deadline)
		if err != nil {
			t.Fatal(err)
		}
		item, attempt, err = workexecution.Start(item, attempt, task.UpdatedAt)
		if err != nil {
			t.Fatal(err)
		}
	}
	update, err := ingressexecution.PruneRestoredPrivateEdge(plan.Capture)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := update.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	report := ingressexecution.Report{
		Result:      ingressexecution.RestoredPrivateEdgePruned,
		Receipt:     &hold.Source,
		PrivateEdge: &observed,
	}
	evidence, err := ingressexecution.ResultReference(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	store := &compactedGitPruneStore{gitRefreshStore: &gitRefreshStore{
		revision: 20, records: make(map[string]*keyvalue.KeyValue),
	}}
	put := func(key string, revision int64, body []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		store.records[key] = &keyvalue.KeyValue{Key: key, Value: body, ModRevision: revision}
	}
	raw, err := recordcodec.Encode(stateKind, state)
	put(Key(state.HostID), state.Revision, raw, err)
	raw, err = workqueue.EncodeTask(task)
	put(workqueue.TaskKey(task.ID), 20, raw, err)
	raw, err = workqueue.EncodeItem(item)
	put(workqueue.ItemKey(item.ID), 20, raw, err)
	raw, err = workqueue.EncodeAttempt(attempt)
	put(workqueue.AttemptKey(attempt.ID), 20, raw, err)
	guards := []keyvalue.Condition{
		{Key: workqueue.TaskKey(task.ID), ModRevision: 20}, {Key: workqueue.ItemKey(item.ID), ModRevision: 20},
		{Key: workqueue.AttemptKey(attempt.ID), ModRevision: 20},
	}
	if recovery {
		raw, err := workqueue.EncodeAttempt(forward)
		put(workqueue.AttemptKey(forward.ID), 19, raw, err)
		guards = append(guards, keyvalue.Condition{Key: workqueue.AttemptKey(forward.ID), ModRevision: 19})
		store.compactedThrough, store.revision = store.revision, store.revision+1
	}
	repository := NewRepository(store)
	wrong := report
	wrong.PrivateEdge = state.PrivateEdge
	if _, err := repository.PrepareGitRefreshPruneResult(ctx, state, store.revision, task, item, attempt, plan, wrong, evidence, guards); err == nil {
		t.Fatal("accepted staged generation as pruned")
	}
	change, err := repository.PrepareGitRefreshPruneResult(
		ctx,
		state,
		store.revision,
		task,
		item,
		attempt,
		plan,
		report,
		evidence,
		guards,
	)
	if err != nil {
		t.Fatal(err)
	}
	item.ActiveAttemptID, item.Phase = "", workexecution.Settled
	if recovery {
		item.Cleanup, item.CleanupResult = workexecution.CleanupComplete, &evidence
		task.Progress.Failed++
	} else {
		item.Outcome, item.Result = workexecution.Succeeded, &evidence
		task.Progress.Succeeded++
	}
	attempt.FinishedAt, attempt.Outcome, attempt.Result = &item.UpdatedAt, workexecution.Succeeded, &evidence
	task.Progress.Running--
	appendWork := func(key string, payload []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		change.Mutations = append(
			change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: payload},
		)
	}
	raw, err = workqueue.EncodeTask(task)
	appendWork(workqueue.TaskKey(task.ID), raw, err)
	raw, err = workqueue.EncodeItem(item)
	appendWork(workqueue.ItemKey(item.ID), raw, err)
	raw, err = workqueue.EncodeAttempt(attempt)
	appendWork(workqueue.AttemptKey(attempt.ID), raw, err)
	if result, err := store.Transact(ctx, change.Conditions, change.Mutations); err != nil || !result.Succeeded {
		t.Fatalf("record prune and Work success: %v", err)
	}
	pruned, err := repository.ReadAt(ctx, state.HostID, store.revision)
	if err != nil || !pruned.MatchesGitRefreshPrunedRestoration(hold) ||
		pruned.MatchesGitRefreshStagedRestoration(hold) ||
		pruned.GitStagedRestoration.Evidence != state.GitStagedRestoration.Evidence {
		t.Fatalf("prune did not preserve held staged evidence: %v", err)
	}
	finished.Task = workqueue.TaskSnapshot{Task: task, Revision: store.revision}
	finished.Items = append(finished.Items, workqueue.ItemSnapshot{Item: item, Revision: store.revision})
	if recovery {
		store.compactedThrough, store.revision = store.revision, store.revision+1
	}
	finished.ReadRevision = store.revision
	proof, err := repository.ReadGitRefreshPruneFinishConditions(ctx, state.HostID, hold, finished)
	if err != nil {
		t.Fatal(err)
	}
	proof = append(proof, keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: finished.Task.Revision})
	for _, member := range finished.Items[:len(finished.Items)-1] {
		raw, err := workqueue.EncodeItem(member.Item)
		key := workqueue.ItemKey(member.Item.ID)
		put(key, member.Revision, raw, err)
		proof = append(proof, keyvalue.Condition{Key: key, ModRevision: member.Revision})
	}
	raw, err = workqueue.EncodeAttempt(restoration)
	put(workqueue.AttemptKey(restoration.ID), 18, raw, err)
	proof = append(proof, keyvalue.Condition{Key: workqueue.AttemptKey(restoration.ID), ModRevision: 18})
	change, err = repository.PrepareGitRefreshRestoredFinish(ctx, state.HostID, hold, finished, proof)
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := workexecution.CompleteTask(task, task.UpdatedAt, task.UpdatedAt.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	raw, err = workqueue.EncodeTask(terminal)
	appendWork(workqueue.TaskKey(task.ID), raw, err)
	if result, err := store.Transact(ctx, change.Conditions, change.Mutations); err != nil || !result.Succeeded {
		t.Fatalf("adopt pruned baseline: %v", err)
	}
	adopted, err := repository.ReadAt(ctx, state.HostID, store.revision)
	if err != nil || adopted.GitRefresh != nil || adopted.GitStagedRestoration != nil ||
		adopted.Active == nil || *adopted.Active != *state.Active || !sameGitRefreshPublication(state.Applied, adopted.Applied) {
		t.Fatalf("adoption modified incumbent Applied state: %v", err)
	}
	baseline := adopted.ServingPrivateEdge()
	if baseline == nil || baseline.Manifest.Generation != observed.Generation || *adopted.PrivateEdge != observed {
		t.Fatal("adoption did not expose the actual monotonic generation to future reviews")
	}
	newHold := hold
	newHold.TaskID, newHold.Manifest = ids.New(ids.KindTask), observed
	if !newHold.MatchesSource(adopted) {
		t.Fatal("future Deploy cannot capture the preserved active routes at the new generation")
	}
	verifyGitPruneSupersedingApply(t, adopted)
}

type compactedGitPruneStore struct {
	*gitRefreshStore
	compactedThrough int64
}

func (store *compactedGitPruneStore) GetMany(
	ctx context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if request.Revision != 0 && request.Revision <= store.compactedThrough {
		return nil, errors.New("requested revision has been compacted")
	}
	return store.gitRefreshStore.GetMany(ctx, request)
}

func verifyGitPruneSupersedingApply(t *testing.T, before State) {
	t.Helper()
	publication := before.Applied.Clone()
	publication.TaskID, publication.Revision = ids.New(ids.KindTask), before.LastIssued+1
	active := ingressexecution.Receipt(*before.Active)
	active.Revision = publication.Revision
	publication.PrivateEdge = ClonePrivateEdgeUpdate(before.ServingPrivateEdge())
	publication.PrivateEdge.PreviousGeneration, publication.PrivateEdge.PreviousDigest = before.PrivateEdge.Generation, before.PrivateEdge.Digest
	publication.PrivateEdge.Manifest.Generation = before.PrivateEdge.Generation + 1
	for i := range publication.PrivateEdge.Manifest.Publications {
		publication.PrivateEdge.Manifest.Publications[i].Capture = active
	}
	before.Pending, before.LastIssued = publication, publication.Revision
	if !before.valid() {
		t.Fatal("future Apply could not stage against the adopted generation")
	}
	observed, err := publication.PrivateEdge.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	after := before
	receipt := Receipt(active)
	after.Applied, after.Pending, after.Active, after.PrivateEdge = publication, nil, &receipt, &observed
	next, ok := replaceActivePrivateEdge(before, after)
	if !ok || next.ActivePrivateEdge != nil || !next.valid() || next.ServingPrivateEdge() != publication.PrivateEdge {
		t.Fatal("new authorized Apply did not supersede its predecessor's baseline")
	}
}

func gitRefreshPrunePlan(
	t *testing.T,
	state State,
	hold GitRefreshReservation,
) ingressexecution.RestoredPrivateEdgePrunePlan {
	t.Helper()
	original := state.GitRefreshOriginalPrivateEdge(hold)
	if original == nil {
		t.Fatal("staged state lost original transport")
	}
	publication := state.GitStagedRestoration.Publication
	candidate := ingressexecution.Receipt{
		RuntimeID: hold.Source.RuntimeID,
		Revision:  publication.Revision,
		Digest:    publication.Digest,
	}
	source := hold.Routes[0].Binding
	successor := publication.PrivateEdge.Manifest.Publications[1].Origin.ReleaseID
	return ingressexecution.RestoredPrivateEdgePrunePlan{
		HostID: state.HostID, TaskID: hold.TaskID,
		Capture: ingressexecution.RestoredPrivateEdgePrune{
			Source: hold.Source, Candidate: candidate, Original: original.Manifest, Staged: *publication.PrivateEdge,
			Observed: *state.PrivateEdge, Selected: []ingressexecution.PrivateEdgePublication{source},
			SourceReleaseID: hold.SourceReleaseID, CandidateReleaseID: successor, Process: hold.Process,
			Drain: []ingressexecution.RestoredCandidateDrainEvidence{{Witness: ingressexecution.RestoredCandidateDrain{
				Source: hold.Source, Candidate: candidate, SourceReleaseID: hold.SourceReleaseID, CandidateReleaseID: successor,
				RouteKey: source.RouteKey, Host: source.Origin.Host, Path: source.Origin.Path, Process: hold.Process, Manifest: *state.PrivateEdge,
			}}},
		},
	}
}
