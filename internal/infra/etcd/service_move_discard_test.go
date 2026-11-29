package etcd

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

func TestMoveDiscardSettlementPreservesExactIncumbent(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		name := "unchanged source"
		if replaced {
			name = "replaced source"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			store := &releaseRenderInputTestStore{newMemoryTaskStore()}
			ledger := &ReleaseLedger{store: store}
			ready := moveDestinationFixture(t)
			move := ready.Reservation
			at := ready.Runtime.Source.AcknowledgedAt
			scope := workexecution.Scope{
				TenantID:      ids.New(ids.KindTenant),
				ProjectID:     ids.New(ids.KindProject),
				EnvironmentID: move.EnvironmentID,
			}
			task := workexecution.Task{
				ID: move.TaskID, Action: workexecution.ActionMove, TargetID: move.ServiceID, Scope: scope,
				Stop: &workexecution.StopRequest{
					Outcome:     workexecution.Cancelled,
					RequestedAt: at,
				}, CreatedAt: at,
			}
			input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}
			evidence := workexecution.Input{ID: input.ID, SHA256: strings.Repeat("d", 64)}
			item := workexecution.Item{
				ID: workexecution.MoveDestinationDiscardWorkID(
					task,
				), TaskID: task.ID, TargetID: move.ServiceID,
				Operation: workexecution.ServiceLifecycle, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
				Placement: workexecution.Placement{
					Executor: workexecution.Agent,
					HostID:   move.DestinationHostID,
				},
				Claims: []workexecution.Claim{
					{HostID: move.DestinationHostID, ScopeID: move.ServiceID},
				},
				Input: &input, CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Minute),
			}
			item, attempt, err := workexecution.Assign(
				item,
				ready.Runtime.Source.Executor,
				ids.New(ids.KindAttempt),
				workexecution.Forward,
				at,
				item.Deadline,
			)
			if err != nil {
				t.Fatal(err)
			}
			item, attempt, err = workexecution.Start(item, attempt, at.Add(time.Second))
			if err != nil {
				t.Fatal(err)
			}
			const original = "exact incumbent bytes"
			canonical := serviceruntimerecord.Key(move.ServiceID)
			sourceRevision, err := store.Put(ctx, canonical, []byte(original))
			if err != nil {
				t.Fatal(err)
			}
			projectionKey := releases.ReleaseProjectionKey(move.ServiceID)
			projection := domain.ServiceProjection{
				EnvironmentID: move.EnvironmentID, ServiceID: move.ServiceID, Revision: 1,
				ServingReleaseID: move.SourceReleaseID, CurrentSuccessfulReleaseID: move.SourceReleaseID,
			}
			projectionBytes, err := releases.EncodeReleaseRecord(
				"service-release-projection",
				projection,
			)
			if err != nil {
				t.Fatal(err)
			}
			projectionRevision, err := store.Put(ctx, projectionKey, projectionBytes)
			if err != nil {
				t.Fatal(err)
			}
			ready.SourceRuntimeRevision, ready.SourceProjection = sourceRevision, projectionRevision
			seedMoveDiscardReleaseHistory(t, store, ready, scope)
			destinationKey := MoveDestinationKey(task.ID)
			revision, err := store.Put(ctx, destinationKey, []byte("ready destination"))
			if err != nil {
				t.Fatal(err)
			}
			capture := MoveDiscardCapture{
				EdgeHostID: ids.New(ids.KindHost), Destination: ready,
				Conditions: []keyvalue.Condition{
					{Key: canonical, ModRevision: sourceRevision},
					{Key: destinationKey, ModRevision: revision},
				},
			}
			view := workqueue.View{
				Task:         workqueue.TaskSnapshot{Task: task},
				Item:         workqueue.ItemSnapshot{Item: item},
				ReadRevision: revision,
			}
			foreign := view
			foreign.Item.Item.Placement.HostID = move.SourceHostID
			foreign.Item.Item.Claims = []workexecution.Claim{
				{HostID: move.SourceHostID, ScopeID: move.ServiceID},
			}
			if _, err := ledger.PrepareMoveDiscardSettlement(ctx, foreign, capture, attempt, evidence, at.Add(2*time.Second)); err == nil {
				t.Fatal("source Host could submit destination discard")
			}
			change, err := ledger.PrepareMoveDiscardSettlement(
				ctx,
				view,
				capture,
				attempt,
				evidence,
				at.Add(2*time.Second),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer keyvalue.ClearMutationValues(change.Mutations)
			if replaced {
				if _, err := store.Put(ctx, canonical, []byte("concurrent incumbent")); err != nil {
					t.Fatal(err)
				}
			}
			result, err := store.Transact(ctx, change.Conditions, change.Mutations)
			if err != nil || result.Succeeded == replaced {
				t.Fatalf(
					"settlement commit: committed=%t replaced=%t err=%v",
					result.Succeeded,
					replaced,
					err,
				)
			}
			read, err := store.GetMany(ctx, keyvalue.GetManyRequest{
				Keys: []string{
					canonical,
					projectionKey,
					destinationKey,
					MoveDiscardReceiptKey(task.ID),
					releases.ReleaseTerminalKey(ready.Runtime.Runtime.ReleaseID),
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer keyvalue.ClearValues(read.Values)
			if read.Values[1].ModRevision != projectionRevision ||
				!bytes.Equal(read.Values[1].Value, projectionBytes) {
				t.Fatal("destination discard rewrote the serving projection")
			}
			if replaced {
				if read.Values[2] == nil || read.Values[3] != nil || read.Values[4] != nil {
					t.Fatal(
						"stale discard emitted partial cleanup or removed the ready destination",
					)
				}
				return
			}
			if read.Values[0].ModRevision != sourceRevision ||
				string(read.Values[0].Value) != original ||
				read.Values[2] != nil {
				t.Fatal("discard did not preserve the source while removing destination readiness")
			}
			receipt, err := recordcodec.Decode[moveDiscardReceipt](
				read.Values[3].Value,
				moveDiscardKind,
			)
			if err != nil || receipt.AttemptID != attempt.ID || receipt.Evidence == nil ||
				*receipt.Evidence != evidence {
				t.Fatalf("discard did not retain exact absence evidence: %v", err)
			}
			terminal, err := releases.DecodeReleaseRecord[domain.TerminalSummary](
				read.Values[4].Value,
				"release-terminal-summary",
			)
			if err != nil || terminal.Outcome != domain.StateAborted ||
				terminal.FinalServingReleaseID != move.SourceReleaseID {
				t.Fatalf(
					"destination discard did not preserve source in Release history: %+v %v",
					terminal,
					err,
				)
			}
		})
	}
}

func seedMoveDiscardReleaseHistory(
	t *testing.T,
	store *releaseRenderInputTestStore,
	ready MoveDestination,
	scope workexecution.Scope,
) {
	t.Helper()
	move := ready.Reservation
	at := ready.Runtime.Source.AcknowledgedAt
	intent := domain.Intent{
		ID: ready.Runtime.Runtime.ReleaseID, ServiceID: move.ServiceID, EnvironmentID: move.EnvironmentID,
		OperationID: ready.OperationID, OriginatingTaskID: move.TaskID, OperationKind: domain.OperationDeploy,
		CreatedAt: at, Actor: "operator", CandidateWorkload: releaseTestWorkloadSeal("registry.example/app:v1"),
		Tag: "v1", Strategy: domain.StrategyRecreate, OnFailure: domain.OnFailureSwitchBack,
		RenderInputID: ids.New(ids.KindConfig), RenderInputDigest: strings.Repeat("e", 64),
		Workspace: domain.Workspace{Kind: domain.WorkspaceTenant, TenantID: scope.TenantID,
			ProjectID: scope.ProjectID, EnvironmentID: scope.EnvironmentID},
	}
	checkpoint := domain.Checkpoint{ReleaseID: intent.ID, State: domain.StatePending, UpdatedAt: at}
	intentHash, err := domain.Digest(intent)
	if err != nil {
		t.Fatal(err)
	}
	checkpointHash, err := domain.Digest(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	manifest := releases.ReleaseStagedManifest{
		PublicationID: ready.PublicationID, OperationID: intent.OperationID, CreatedAt: at,
		Members: []releases.ReleaseStagedMemberRef{{
			ReleaseID: intent.ID, ServiceID: intent.ServiceID, IntentDigest: intentHash, CheckpointDigest: checkpointHash,
		}},
	}
	for _, record := range []struct {
		key, kind string
		value     any
	}{
		{releases.ReleaseIntentStagingKey(ready.PublicationID, intent.ID), "release-intent", intent},
		{releases.ReleaseCheckpointStagingKey(ready.PublicationID, intent.ID), "release-checkpoint", checkpoint},
		{releases.ReleaseManifestStagingKey(ready.PublicationID), "release-staged-manifest", manifest},
	} {
		value, err := releases.EncodeReleaseRecord(record.kind, record.value)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Put(t.Context(), record.key, value); err != nil {
			t.Fatal(err)
		}
	}
}
