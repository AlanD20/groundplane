package backingservices

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresAdoptionFenceCoPublishesOneUseActionsAndCleanReceipt(t *testing.T) {
	basis := managedAdoptionFenceFixture(t)
	attempt := basis.View.Attempt.Attempt
	start := *attempt.StartedAt
	keys := managedAdoptionFenceKeys(attempt.WorkItemID)
	checkpointKey := workqueue.CheckpointKey(attempt.ID)
	revision := basis.View.Work.ReadRevision
	rows := make(map[string]*keyvalue.KeyValue)
	for _, guard := range basis.Guards {
		if guard.ModRevision > 0 {
			rows[guard.Key] = &keyvalue.KeyValue{Key: guard.Key, Version: 1, ModRevision: guard.ModRevision}
		}
	}
	commit := func(change workqueue.Change) bool {
		for _, guard := range change.Conditions {
			if !keyvalue.ConditionMatchesRead(guard, rows[guard.Key]) {
				return false
			}
		}
		revision++
		for _, write := range change.Mutations {
			version := int64(1)
			if old := rows[write.Key]; old != nil {
				version = old.Version + 1
			}
			rows[write.Key] = &keyvalue.KeyValue{
				Key:         write.Key,
				ModRevision: revision,
				Version:     version,
				Value:       write.Value,
			}
		}
		return true
	}
	reopen := func() managedAdoptionFenceChain {
		t.Helper()
		if row := rows[checkpointKey]; row != nil {
			checkpoint, err := workqueue.DecodeCheckpoint(row.Value)
			if err != nil {
				t.Fatal(err)
			}
			basis.View.Checkpoint = workqueue.CheckpointSnapshot{Record: &checkpoint, Revision: row.ModRevision}
		}
		basis.View.Work.ReadRevision = revision
		chain, err := basis.openFenceChain([]*keyvalue.KeyValue{rows[keys[0]], rows[keys[1]], rows[keys[2]]})
		if err != nil {
			t.Fatal(err)
		}
		return chain
	}
	chain := reopen()
	shutdownKind := executionplan.ManagedPostgresAdoptionRequestShutdown
	if _, err := prepareManagedAdoptionFenceAction(basis, chain, basis.action(shutdownKind, 1), start); err == nil {
		t.Fatal("shutdown can bypass durable restart exclusion")
	}
	disable := basis.action(executionplan.ManagedPostgresAdoptionDisableRestart, 0)
	first, err := prepareManagedAdoptionFenceAction(basis, chain, disable, start.Add(time.Second))
	if err != nil || first.Grant.Fresh || first.Grant.Revision != 0 {
		t.Fatalf("uncommitted proposal permitted effects: %v", err)
	}
	racing, err := prepareManagedAdoptionFenceAction(basis, chain, disable, start.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	claimKey := basis.Guards[0].Key
	rows[claimKey].ModRevision++
	if commit(first.Change) {
		t.Fatal("grant ignored lost running ownership")
	}
	rows[claimKey].ModRevision--
	if !commit(first.Change) || commit(racing.Change) {
		t.Fatal("exact restart exclusion was not admitted once")
	}
	chain = reopen()
	replay, err := prepareManagedAdoptionFenceAction(basis, chain, disable, start.Add(5*time.Second))
	if err != nil || replay.Grant.Revision != rows[keys[0]].ModRevision || replay.Grant.Fresh ||
		len(replay.Change.Mutations) != 0 || !replay.Grant.AdmittedAt.Equal(first.Grant.AdmittedAt) {
		t.Fatalf("lost response reopened a mutation permission: %v", err)
	}
	if _, err := prepareManagedAdoptionFenceAction(basis, chain, basis.action(shutdownKind, chain.DisableRevision+1), start.Add(5*time.Second)); err == nil {
		t.Fatal("shutdown accepted a substituted disable revision")
	}
	shutdown, err := prepareManagedAdoptionFenceAction(
		basis,
		chain,
		basis.action(shutdownKind, chain.DisableRevision),
		start.Add(5*time.Second),
	)
	if err != nil || !commit(shutdown.Change) {
		t.Fatalf("could not atomically admit the exact shutdown: %v", err)
	}
	chain = reopen()
	facts := basis.Reservation.plan.Preflight
	report := executionplan.ManagedPostgresAdoptionFenceReport{
		AttemptID:        attempt.ID,
		WorkInput:        attempt.Input,
		Approved:         basis.Approved,
		DisableRevision:  chain.DisableRevision,
		ShutdownRevision: chain.ShutdownRevision,
		ContainerID:      facts.ContainerID,
		Storage:          facts.Storage,
		VolumeID:         facts.VolumeID,
		VolumeKey:        facts.VolumeKey,
		ConsumerDockerID: facts.ConsumerDockerID,
		EndpointID:       facts.ConsumerEndpointID,
		StartedAt:        facts.StartedAt,
		FinishedAt:       start.Add(6 * time.Second),
		ObservedAt:       start.Add(7 * time.Second),
		Exited:           true,
		RestartDisabled:  true,
		AliasVacant:      true,
	}
	for _, edit := range []func(*executionplan.ManagedPostgresAdoptionFenceReport){
		func(r *executionplan.ManagedPostgresAdoptionFenceReport) { r.Storage.Inode++ },
		func(r *executionplan.ManagedPostgresAdoptionFenceReport) { r.AliasVacant = false },
		func(r *executionplan.ManagedPostgresAdoptionFenceReport) { r.ExitCode = 137 },
		func(r *executionplan.ManagedPostgresAdoptionFenceReport) {
			r.FinishedAt = chain.Shutdown.AdmittedAt.Add(-time.Nanosecond)
		},
	} {
		changed := report
		edit(&changed)
		if _, err := prepareManagedAdoptionFenceReceipt(basis, chain, changed, start.Add(8*time.Second)); err == nil {
			t.Fatal("invalid physical fence evidence advanced native Work")
		}
	}
	receipt, err := prepareManagedAdoptionFenceReceipt(basis, chain, report, start.Add(8*time.Second))
	if err != nil || !commit(receipt.Change) {
		t.Fatalf("clean fence was not co-published with checkpoint: %v", err)
	}
	chain = reopen()
	again, err := prepareManagedAdoptionFenceReceipt(basis, chain, report, start.Add(time.Minute))
	if err != nil || again.Revision != rows[keys[2]].ModRevision || again.Proof != receipt.Proof ||
		len(again.Change.Mutations) != 0 {
		t.Fatalf("receipt replay did not reopen exact committed proof: %v", err)
	}
	report.ObservedAt = report.ObservedAt.Add(time.Nanosecond)
	if _, err := prepareManagedAdoptionFenceReceipt(basis, chain, report, start.Add(time.Minute)); err == nil {
		t.Fatal("different observation overwrote immutable fence receipt")
	}
	rows[keys[2]].ModRevision--
	if _, err := basis.openFenceChain([]*keyvalue.KeyValue{rows[keys[0]], rows[keys[1]], rows[keys[2]]}); err == nil {
		t.Fatal("separately written receipt reopened against a native checkpoint")
	}
}

func managedAdoptionFenceFixture(t *testing.T) managedAdoptionFenceBasis {
	t.Helper()
	at := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	project, environment, service := ids.New(ids.KindProject), ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	identity := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	plan := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	work := workexecution.Input{ID: plan.ID, SHA256: strings.Repeat("b", 64)}
	task := workexecution.Task{
		ID:     ids.New(ids.KindTask),
		Actor:  workexecution.OperatorActor,
		Action: workexecution.ActionUpdate,
		Scope: workexecution.Scope{
			ProjectID:     project,
			EnvironmentID: environment,
		},
		TargetID:       project,
		Intent:         work,
		AcceptedIntent: &plan,
		CreatedAt: at.Add(
			-time.Minute,
		),
		UpdatedAt:           at,
		Deadline:            at.Add(time.Hour),
		ExpectedItems:       1,
		PublicationComplete: true,
		Progress:            workexecution.Progress{Running: 1},
	}
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     task.ID,
		WorkItemID: ManagedPostgresAdoptionWorkID(task),
		Number:     1,
		Executor:   identity,
		Direction:  workexecution.Forward,
		Input:      work,
		AssignedAt: at.Add(-time.Second),
		StartedAt:  &at,
		Deadline:   at.Add(15 * time.Second),
	}
	item := workexecution.Item{
		ID:        attempt.WorkItemID,
		TaskID:    task.ID,
		Operation: workexecution.BackingChange,
		TargetID:  service,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: identity.HostID},
		Input:     &work,
		Claims: []workexecution.Claim{
			{ScopeID: environment},
			{ScopeID: service},
		},
		Phase:           workexecution.Running,
		Cleanup:         workexecution.CleanupNone,
		AttemptNumber:   attempt.Number,
		ActiveAttemptID: attempt.ID,
		CreatedAt:       task.CreatedAt,
		UpdatedAt:       at,
		Deadline:        task.Deadline,
	}
	view := workqueue.ResumeView{Work: workqueue.View{Task: workqueue.TaskSnapshot{Task: task, Revision: 20},
		Item: workqueue.ItemSnapshot{Item: item, Revision: 20}, ReadRevision: 20},
		Attempt: workqueue.AttemptSnapshot{
			Attempt:  attempt,
			Revision: 20,
		}, ActiveAttempt: true, CurrentExecutor: true, ExecutorRevision: 10}
	if !managedAdoptionNativeRunning(view) {
		t.Fatal("valid native running fixture was rejected")
	}
	parked := view
	parked.Work.Task.Task.PublicationComplete = false
	if managedAdoptionNativeRunning(parked) {
		t.Fatal("parked Work authorized an effect")
	}
	target := backingchange.FenceTarget{ContainerID: strings.Repeat("c", 64), StartedAt: at.Add(-time.Hour),
		DataVolumeID: ids.New(ids.KindVolume), DataVolumeKey: "retained", ServiceID: service}
	facts := executionplan.ManagedPostgresAdoptionPreflight{
		ContainerID:        target.ContainerID,
		StartedAt:          target.StartedAt,
		VolumeID:           target.DataVolumeID,
		VolumeKey:          target.DataVolumeKey,
		Storage:            backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		ConsumerDockerID:   strings.Repeat("d", 64),
		ConsumerEndpointID: strings.Repeat("e", 64),
	}
	return managedAdoptionFenceBasis{View: view, Approved: plan, Reservation: managedAdoptionReservationSnapshot{
		plan: executionplan.ManagedPostgresAdoptionPlan{Preflight: facts}, guard: keyvalue.Condition{ModRevision: 15},
		prior: executionplan.PostgresRecoveryCatalogTarget{
			Predecessor: backingchange.DirectPredecessor{Target: target},
		}},
		Guards: []keyvalue.Condition{{Key: workqueue.ClaimKey(item.Claims[0]), ModRevision: 19},
			{
				Key:         workqueue.ItemKey(item.ID),
				ModRevision: 20,
			}, {Key: workqueue.AttemptKey(attempt.ID), ModRevision: 20}}}
}
