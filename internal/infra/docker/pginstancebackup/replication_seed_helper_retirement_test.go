package pginstancebackup

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestUnlaunchedReplicationSeedHelperRetirementIsOneUse(t *testing.T) {
	tests := []struct {
		name      string
		mode      string
		inspect   int
		remove    int
		success   bool
		checkedID bool
	}{
		{
			name:      "lost Docker reply with exact name and ID absent",
			inspect:   2,
			remove:    1,
			success:   true,
			checkedID: true,
		},
		{name: "lookup shows no helper", mode: "absent", inspect: 1, success: true},
		{name: "lost durable grant reply prevents removal", mode: "lost-grant", inspect: 1},
		{name: "same name mapped to different full ID after grant", mode: "substitute", inspect: 2},
		{name: "helper started after grant", mode: "started", inspect: 2},
		{name: "replayed grant checks name and original full ID", mode: "replay", success: true, checkedID: true},
		{name: "replay finds original full ID under another name", mode: "renamed", checkedID: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input, helper := replicationSeedHelperRetirementFixture(t)
			if test.mode == "absent" {
				helper = backingchange.PostgresReplicationSeedLaunch{}
			}
			grant := backingchange.PostgresReplicationSeedHelperGrant{
				Actor: input.Actor, Revision: input.Request.SlotReceiptRevision + 1,
			}
			inspects, removals := 0, 0
			checkedID := false
			effects := replicationSeedHelperRetirementEffects{
				inspect: func(context.Context) (backingchange.PostgresReplicationSeedLaunch, error) {
					inspects++
					current := helper
					if inspects == 2 && test.mode == "substitute" {
						current.HelperContainerID = strings.Repeat("d", 64)
					}
					if inspects == 2 && test.mode == "started" {
						current.CreatedOnly = false
					}
					return current, nil
				},
				requireAbsent: func(_ context.Context, id string) error {
					if id != helper.HelperContainerID {
						t.Fatalf("checked wrong retained helper ID %q", id)
					}
					checkedID = id != ""
					if test.mode == "renamed" {
						return errors.New("retained full ID still present")
					}
					return nil
				},
				remove: func(_ context.Context, id string) error {
					if grant.Preflight.Helper != helper || id != helper.HelperContainerID {
						t.Fatalf("removed %q outside exact admission", id)
					}
					removals++
					return errors.New("Docker removal response lost")
				},
			}
			got, err := retireUnlaunchedReplicationSeedHelper(
				t.Context(),
				input,
				effects,
				func(_ context.Context, before *backingchange.PostgresReplicationSeedHelperPreflight) (backingchange.PostgresReplicationSeedHelperGrant, error) {
					if before == nil {
						if test.mode != "replay" && test.mode != "renamed" {
							return backingchange.PostgresReplicationSeedHelperGrant{}, nil
						}
						grant.Replay = true
						before = &backingchange.PostgresReplicationSeedHelperPreflight{
							SlotReceiptRevision: input.Request.SlotReceiptRevision, Helper: helper, ObservedAt: time.Now().UTC(),
						}
					}
					if test.mode == "lost-grant" {
						return backingchange.PostgresReplicationSeedHelperGrant{}, errors.New(
							"Controller response lost",
						)
					}
					grant.Preflight, grant.AdmittedAt = *before, time.Now().UTC()
					grant.ExpiresAt = grant.AdmittedAt.Add(backingchange.PostgresReplicationSeedHelperRetirementWindow)
					return grant, nil
				},
			)
			if (err == nil) != test.success || inspects != test.inspect || removals != test.remove ||
				checkedID != test.checkedID {
				t.Fatalf(
					"wrong retirement boundary: inspected %d, removed %d, checked retained ID %t, receipt %+v, error %v",
					inspects,
					removals,
					checkedID,
					got,
					err,
				)
			}
			if test.success && got.Validate(grant, input.Actor) != nil ||
				!test.success && got != (backingchange.PostgresReplicationSeedHelperRetired{}) {
				t.Fatalf("returned an unrelated retirement receipt: %+v", got)
			}
		})
	}
}

func replicationSeedHelperRetirementFixture(
	t *testing.T,
) (PostgresReplicationSeedHelperRetirementInput, backingchange.PostgresReplicationSeedLaunch) {
	t.Helper()
	request, admission := replicationSeedExecutionFixture(t)
	started := time.Now().UTC().Add(-time.Minute)
	original := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	actor := original
	actor.Generation++
	attempt := &request.Attempt
	attempt.TaskID, attempt.WorkItemID, attempt.Number = ids.New(ids.KindTask), ids.New(ids.KindWorkItem), 1
	attempt.AssignedAt, attempt.StartedAt, attempt.Deadline = started, &started, started.Add(time.Second)
	attempt.Direction, attempt.Executor, attempt.Input = workexecution.Forward, original, request.SlotReceiptEvidence
	receipt := &request.SlotReceipt
	receipt.Intent.AttemptID, receipt.Intent.TaskID, receipt.Intent.WorkItemID = attempt.ID, attempt.TaskID, attempt.WorkItemID
	receipt.Intent.Effect.Plan, receipt.GrantRevision = attempt.Input, request.SlotReceiptRevision-1
	helper := admission.Launch
	helper.ObservedAt = time.Now().UTC()
	return PostgresReplicationSeedHelperRetirementInput{Request: request, Actor: actor,
		ConfirmClaim: func(ctx context.Context, observed workexecution.Attempt, current workexecution.Identity) error {
			if !workexecution.SameAssignment(observed, *attempt) || current != actor {
				return errors.New("recovery left exact Work claim")
			}
			return ctx.Err()
		}}, helper
}
