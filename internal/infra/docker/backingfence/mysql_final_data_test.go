package backingfence

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestMySQLFinalDataRequiresCommittedFenceAndFollowingGrant(t *testing.T) {
	tests := []struct {
		name   string
		change func(*MySQLFinalDataInput)
	}{
		{name: "exact committed fence"},
		{name: "missing native receipt", change: func(input *MySQLFinalDataInput) { input.FenceAck = nil }},
		{name: "changed observed bridge", change: func(input *MySQLFinalDataInput) {
			input.FenceReport = proto.CloneOf(input.FenceReport)
			input.FenceReport.GetAbsence().ConsumerDockerId = strings.Repeat("a", 64)
		}},
		{name: "same revision as fence receipt", change: func(input *MySQLFinalDataInput) {
			input.FinalDataRevision = input.FenceAck.GetReceiptRevision()
		}},
		{name: "next grant follows different fence proof", change: func(input *MySQLFinalDataInput) {
			input.FinalDataGrant.After.SHA256 = strings.Repeat("f", 64)
		}},
		{name: "different attempt", change: func(input *MySQLFinalDataInput) {
			input.Fence.Attempt.ID = ids.New(ids.KindAttempt)
		}},
		{name: "different candidate", change: func(input *MySQLFinalDataInput) {
			input.FinalDataGrant.Target.VolumeID = ids.New(ids.KindVolume)
		}},
	}
	for _, trial := range tests {
		t.Run(trial.name, func(t *testing.T) {
			input, at := mySQLFinalDataFixture(t)
			if trial.change != nil {
				trial.change(&input)
			}
			observed, err := openMySQLFinalDataFence(input, at)
			if trial.change == nil {
				if err != nil || observed.Absence == nil {
					t.Fatalf("committed fence was rejected: %v", err)
				}
			} else if err == nil || observed.Absence != nil {
				t.Fatal("foreign or uncommitted fence was accepted")
			}
		})
	}
}

func TestMySQLFinalDataRechecksTreeAndCommittedMissingPrimaryCensus(t *testing.T) {
	for _, trial := range []struct {
		name        string
		treeChanged bool
		bridgeMoved bool
	}{
		{name: "matching tree and original absence"},
		{name: "hash changed", treeChanged: true},
		{name: "different previously acknowledged bridge", bridgeMoved: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			executor, _, census := mySQLAbsenceCensusFixture(t)
			want, err := executor.proveBoundMySQLAbsence(
				t.Context(),
				census,
				func(context.Context) error { return nil },
			)
			if err != nil {
				t.Fatal(err)
			}
			if trial.bridgeMoved {
				want.ConsumerDockerID = strings.Repeat("f", 64)
			}
			checks := 0
			err = executor.verifyMySQLFinalData(
				t.Context(),
				MySQLFinalDataInput{},
				executionplan.MySQLFenceObservation{Absence: &want},
				census,
				nil,
				func(context.Context) error {
					checks++
					return nil
				},
				func(context.Context) error {
					if trial.treeChanged {
						return errors.New("tree does not match the retained immutable transfer")
					}
					return nil
				},
			)
			if trial.treeChanged {
				if checks != 0 || err == nil {
					t.Fatal("changed data was accepted before the fresh census")
				}
				return
			}
			if checks != 2 || (err != nil) != trial.bridgeMoved {
				t.Fatalf("the final census did not reconcile the committed proof: %v", err)
			}
		})
	}
}

func mySQLFinalDataFixture(t *testing.T) (MySQLFinalDataInput, time.Time) {
	t.Helper()
	at := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	ref := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	}
	artifact, prior := ref(), ref()
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Mode: backingchange.Direct, Operation: backingchange.RestoreInstance, Maintenance: true,
		RecoveryPoint: ids.New(ids.KindRecoveryPoint), RestoreArtifact: &artifact, PriorAbsence: &prior,
		CandidateInput: ref(), CandidateVolume: ids.New(ids.KindVolume), Consumers: ref()}
	planRef, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	began := at.Add(-time.Hour)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		WorkItemID: ids.New(ids.KindWorkItem),
		TaskID:     ids.New(ids.KindTask),
		Number:     1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			AgentID:    ids.New(ids.KindAgent),
			HostID:     ids.New(ids.KindHost),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Input:      planRef,
		AssignedAt: began,
		StartedAt:  &began,
		Deadline:   at.Add(time.Hour),
	}
	progress := beginMySQLFinalDataFixture(t, plan, backingchange.Cutover{Plan: planRef})
	verified := backingchange.Receipt{Effect: *progress.Pending, Proof: ref(),
		Observed: backingchange.RuntimeGeneration{Runtime: ref(), VolumeID: plan.CandidateVolume}}
	progress = beginMySQLFinalDataFixture(
		t,
		plan,
		backingchange.Cutover{Plan: planRef, Receipts: []backingchange.Receipt{verified}},
	)
	fence := backingchange.Receipt{Effect: *progress.Pending, Observed: progress.Pending.Target, Proof: ref()}
	progress = beginMySQLFinalDataFixture(
		t,
		plan,
		backingchange.Cutover{Plan: planRef, Receipts: []backingchange.Receipt{verified, fence}},
	)
	const fenceRevision, receiptRevision, finalRevision = 42, 43, 44
	scope, err := executionplan.EncodeMySQLFenceCandidateRequest(attempt, fence.Effect, fenceRevision)
	if err != nil {
		t.Fatal(err)
	}
	report, err := executionplan.EncodeMySQLFenceReport(scope, executionplan.MySQLFenceObservation{
		ObservedAt: at.Add(-time.Minute), Absence: &backingchange.MySQLFenceAbsence{
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service,
			ConsumerNetworkID: ids.New(ids.KindNetwork), ConsumerDockerID: strings.Repeat("2", 64),
			DormantCandidateID: strings.Repeat("3", 64), ObservedVolumeIDs: []string{plan.CandidateVolume},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ack, err := executionplan.EncodeMySQLFenceReceiptAck(report, fence, receiptRevision)
	if err != nil {
		t.Fatal(err)
	}
	return MySQLFinalDataInput{Fence: MySQLDirectFenceInput{Attempt: attempt, Plan: plan, Grant: fence.Effect,
		GrantRevision: fenceRevision, Verified: verified}, FenceReport: report, FenceAck: ack,
		FenceGrantedAt: at.Add(
			-time.Minute * 2,
		), FinalDataGrant: *progress.Pending, FinalDataRevision: finalRevision}, at
}

func beginMySQLFinalDataFixture(
	t *testing.T,
	plan backingchange.Plan,
	cutover backingchange.Cutover,
) backingchange.Cutover {
	t.Helper()
	granted, err := cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	return granted
}
