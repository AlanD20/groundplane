package backingservices

import (
	"context"
	"slices"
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
)

func TestPostgresRollbackPromotionRequiresSameReviewAndExplicitWriteLoss(t *testing.T) {
	ctx := t.Context()
	project, environment, forward := ids.New(ids.KindProject), ids.New(ids.KindEnvironment), ids.New(ids.KindTask)
	fixture := &rollbackServiceFixture{forward: forward, source: backingchange.PostgresRollbackReviewSource{
		Forward: change.Plan{BackingProject: project, Environment: environment},
		Plan: change.RollbackPlan{
			Mode:                    change.Direct,
			CandidateMayHaveWritten: true,
			ForwardHistorySHA256:    strings.Repeat("d", 64),
			ForwardPlan:             rollbackTestInput("a"),
			Request: change.RollbackRequest{Retained: change.RuntimeGeneration{
				Runtime: rollbackTestInput("b"), VolumeID: ids.New(ids.KindVolume)}},
			Candidate: change.RuntimeGeneration{Runtime: rollbackTestInput("c"), VolumeID: ids.New(ids.KindVolume)},
		},
		Conditions: []keyvalue.Condition{{Key: "/test/current-restore", ModRevision: 7}},
	}}
	ready := keyvalue.Condition{Key: "/test/rollback-agent", ModRevision: 8}
	checks := 0
	service := &PostgresRollbackService{
		ledger: fixture,
		readiness: func(context.Context, backingchange.PostgresRollbackReviewSource) ([]keyvalue.Condition, error) {
			checks++
			return []keyvalue.Condition{ready}, nil
		},
	}
	review, err := service.Review(
		ctx,
		PostgresRollbackReviewRequest{BackingProjectID: project, RestoreTaskID: forward, DiscardCandidateWrites: true},
	)
	if err != nil || !review.ApplyAvailable || !review.CandidateMayHaveWritten || !review.DiscardCandidateWrites ||
		review.OriginalVolumeID == review.CandidateVolumeID {
		t.Fatalf("expected the exact write-loss review: %+v, %v", review, err)
	}
	at := time.Now().UTC()
	snapshot := workqueue.TaskSnapshot{
		Revision: 9,
		Task: workexecution.Task{ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor,
			Action: workexecution.ActionRollback, Scope: workexecution.Scope{ProjectID: project, EnvironmentID: environment}, TargetID: project},
	}
	input := PostgresRollbackApplyRequest{
		BackingProjectID:       project,
		RestoreTaskID:          forward,
		Approval:               review.Approval,
		DiscardCandidateWrites: true,
	}
	withoutConsent := input
	withoutConsent.DiscardCandidateWrites = false
	if _, err := service.prepareAcceptedRollback(ctx, snapshot, 9, at, withoutConsent); err == nil ||
		fixture.prepared != 0 ||
		checks != 0 {
		t.Fatalf("rollback progressed without explicit write-loss consent: %v", err)
	}
	prepared, err := service.prepareAcceptedRollback(ctx, snapshot, 9, at, input)
	if err != nil || fixture.prepared != 1 || checks != 1 || prepared.Task.ID != snapshot.Task.ID ||
		!slices.Contains(
			prepared.Authority.Conditions,
			ready,
		) || !slices.Contains(prepared.Authority.Conditions, fixture.source.Conditions[0]) {
		t.Fatalf("exact approval did not join the expected native authority: %+v, %v", prepared, err)
	}
	fixture.source.Plan.ForwardHistorySHA256 = strings.Repeat("f", 64)
	if _, err := service.prepareAcceptedRollback(ctx, snapshot, 10, at, input); err == nil || fixture.prepared != 1 ||
		checks != 1 {
		t.Fatalf("changed forward history reached execution preparation: %v", err)
	}
}

type rollbackServiceFixture struct {
	forward  string
	source   backingchange.PostgresRollbackReviewSource
	prepared int
}

func (fixture *rollbackServiceFixture) ReadPostgresRollbackReview(
	_ context.Context,
	project, task, review string,
	discard bool,
) (
	backingchange.PostgresRollbackReviewSource, error,
) {
	if project != fixture.source.Forward.BackingProject || task != fixture.forward {
		return backingchange.PostgresRollbackReviewSource{}, invalidPostgresRollback()
	}
	source := fixture.source
	source.Plan.Request.ID, source.Plan.Request.DiscardCandidateWrites = review, discard
	approval, err := source.Plan.Reference()
	source.Approval = approval
	return source, err
}

func (*rollbackServiceFixture) PrepareManagedPostgresRollbackWork(context.Context, *backupplanning.Planner,
	workqueue.TaskSnapshot, string, workexecution.Input, bool, time.Time,
) (backingchange.PreparedPostgresRollback, error) {
	return backingchange.PreparedPostgresRollback{}, invalidPostgresRollback()
}

func (fixture *rollbackServiceFixture) PrepareDirectPostgresRollbackWork(_ context.Context, _ *backupplanning.Planner,
	accepted workqueue.TaskSnapshot, _ string, _ workexecution.Input, _ bool, _ time.Time,
) (backingchange.PreparedPostgresRollback, error) {
	fixture.prepared++
	return backingchange.PreparedPostgresRollback{
		Task: accepted.Task,
		Item: workexecution.Item{TaskID: accepted.Task.ID},
		Authority: workqueue.Change{
			Conditions: fixture.source.Conditions, Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: "/test/rollback", Value: []byte("approved")}},
		},
	}, nil
}

func rollbackTestInput(digit string) workexecution.Input {
	return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(digit, 64)}
}
