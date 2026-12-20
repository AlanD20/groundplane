package backingservices

import (
	"context"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestManagedPostgresRollbackApplyRequiresSealedApprovalAndReadyAgent(t *testing.T) {
	t.Parallel()
	project, environment, forward := ids.New(ids.KindProject), ids.New(ids.KindEnvironment), ids.New(ids.KindTask)
	blueprint, original, candidate := ids.New(ids.KindTask), ids.New(ids.KindVolume), ids.New(ids.KindVolume)
	fixture := &managedRollbackReviewFixture{
		project: project, task: forward,
		source: backingchange.PostgresRollbackReviewSource{OriginalBlueprintID: blueprint,
			Forward:  change.Plan{BackingProject: project, Environment: environment},
			Approval: workexecution.Input{SHA256: strings.Repeat("a", 64)},
			Plan: change.RollbackPlan{Mode: change.Managed, CandidateMayHaveWritten: true,
				Request:   change.RollbackRequest{Retained: change.RuntimeGeneration{VolumeID: original}},
				Candidate: change.RuntimeGeneration{VolumeID: candidate}}},
	}
	available := false
	ready := keyvalue.Condition{Key: "/test/managed-rollback-agent", ModRevision: 8}
	service := &PostgresRollbackService{
		ledger: fixture,
		readiness: func(context.Context, backingchange.PostgresRollbackReviewSource) ([]keyvalue.Condition, error) {
			if !available {
				return nil, errs.New(errs.KindRequestUnavailable, "Agent is unavailable")
			}
			return []keyvalue.Condition{ready}, nil
		},
	}
	input := PostgresRollbackReviewRequest{
		BackingProjectID:       project,
		RestoreTaskID:          forward,
		DiscardCandidateWrites: true,
	}
	review, err := service.Review(t.Context(), input)
	if err != nil || review.ApplyAvailable || review.Approval != fixture.source.Approval ||
		review.OriginalBlueprintID != blueprint ||
		review.OriginalVolumeID != original ||
		review.CandidateVolumeID != candidate ||
		!review.CandidateMayHaveWritten ||
		!review.DiscardCandidateWrites {
		t.Fatalf("read-only review lost the Managed approval or selected a Direct reader: %+v, %v", review, err)
	}
	for _, invalid := range []PostgresRollbackReviewRequest{
		{BackingProjectID: ids.New(ids.KindProject), RestoreTaskID: forward},
		{BackingProjectID: project, RestoreTaskID: ids.New(ids.KindTask)},
	} {
		if _, err := service.Review(t.Context(), invalid); err == nil {
			t.Fatal("returned review for a different source project or restore Task")
		}
	}
	at := time.Now().UTC()
	snapshot := workqueue.TaskSnapshot{
		Revision: 9,
		Task: workexecution.Task{ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor,
			Action: workexecution.ActionRollback, Scope: workexecution.Scope{ProjectID: project, EnvironmentID: environment}, TargetID: project},
	}
	apply := PostgresRollbackApplyRequest{
		BackingProjectID:       project,
		RestoreTaskID:          forward,
		Approval:               review.Approval,
		DiscardCandidateWrites: true,
	}
	if _, err := service.prepareAcceptedRollback(t.Context(), snapshot, 9, at, apply); err == nil ||
		fixture.managed != 0 {
		t.Fatalf("Managed rollback reached native preparation without a ready Agent: %v", err)
	}
	available = true
	if review, err := service.Review(t.Context(), input); err != nil || !review.ApplyAvailable {
		t.Fatalf("Managed rollback did not become available: %+v, %v", review, err)
	}
	stale := apply
	stale.Approval.SHA256 = strings.Repeat("b", 64)
	if _, err := service.prepareAcceptedRollback(t.Context(), snapshot, 9, at, stale); err == nil ||
		fixture.managed != 0 {
		t.Fatalf("stale Managed approval reached native preparation: %v", err)
	}
	prepared, err := service.prepareAcceptedRollback(t.Context(), snapshot, 9, at, apply)
	if err != nil || fixture.managed != 1 || fixture.prepared != 0 || prepared.Task.ID != snapshot.Task.ID ||
		len(prepared.Authority.Conditions) != 1 || prepared.Authority.Conditions[0] != ready {
		t.Fatalf("Managed approval did not join the native authority and exact Agent guard: %+v, %v", prepared, err)
	}
}

type managedRollbackReviewFixture struct {
	rollbackServiceFixture
	project string
	task    string
	source  backingchange.PostgresRollbackReviewSource
	managed int
}

func (fixture *managedRollbackReviewFixture) ReadPostgresRollbackReview(
	_ context.Context,
	project, task, review string,
	discard bool,
) (
	backingchange.PostgresRollbackReviewSource, error,
) {
	if fixture.project != project || fixture.task != task {
		return backingchange.PostgresRollbackReviewSource{}, invalidPostgresRollback()
	}
	fixture.source.Approval.ID = review
	fixture.source.Plan.Request.DiscardCandidateWrites = discard
	return fixture.source, nil
}

func (fixture *managedRollbackReviewFixture) PrepareManagedPostgresRollbackWork(
	_ context.Context,
	_ *backupplanning.Planner,
	accepted workqueue.TaskSnapshot,
	_ string,
	_ workexecution.Input,
	_ bool,
	_ time.Time,
) (backingchange.PreparedPostgresRollback, error,
) {
	fixture.managed++
	return backingchange.PreparedPostgresRollback{
		Task: accepted.Task,
		Item: workexecution.Item{TaskID: accepted.Task.ID},
		Authority: workqueue.Change{
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: "/test/managed-rollback", Value: []byte("approved")},
			},
		},
	}, nil
}
