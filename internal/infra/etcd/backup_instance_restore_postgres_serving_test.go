package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

type postgresRestoreTerminalFixture struct {
	store         *memoryHierarchyStore
	reprobe       bool
	checkRollback bool
}

func verifyPostgresServingReceipt(
	t *testing.T,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	endpointRevision int64,
	started executionplan.StartedBackingPostgresCandidate,
	at time.Time,
	commit func(...workqueue.Change) int64,
	terminalStore ...postgresRestoreTerminalFixture,
) {
	t.Helper()
	ctx := t.Context()
	inputs, _, err := repository.ReadInstanceInputs(ctx, ref, endpointRevision)
	if err != nil {
		t.Fatal(err)
	}
	reprobe := len(terminalStore) > 0 && terminalStore[0].reprobe
	replacement := len(terminalStore) > 0 && (len(inputs.Access) == 0 || reprobe)
	var grant ledger.PreparedInstanceGrant
	if replacement {
		view, readErr := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, endpointRevision)
		if readErr != nil {
			t.Fatal(readErr)
		}
		at = view.Attempt.Attempt.Deadline.Add(time.Second)
		grant.PreparedGrant, err = prepareReplacementPostgresServingGrant(
			t,
			queue,
			repository,
			ref,
			endpointRevision,
			at,
			commit,
			reprobe,
		)
	} else {
		grant, err = repository.PrepareInstanceGrant(ctx, ref, endpointRevision, 6, at)
	}
	if err != nil || grant.Effect.Step != change.VerifyServing {
		t.Fatalf("committed Direct endpoint did not make serving verification available: %#v, %v", grant, err)
	}
	grantRevision := commit(grant.Change)
	request := ledger.PostgresServingRequest{
		GrantRevision: grantRevision,
		Observation: executionplan.PostgresServingObservation{
			Candidate: started, ServerVersion: "16.13", PostmasterStartedAt: started.StartedAt.Truncate(time.Microsecond), ObservedAt: at.Add(time.Second),
		},
	}
	credentialScope := postgrescandidateaccess.ServingRequest{GrantRevision: grantRevision,
		EndpointProof: grant.Effect.After, Observation: request.Observation}
	if _, err := repository.PreparePostgresServingCredentials(ctx, ref, endpointRevision, credentialScope, request.Observation.ObservedAt); err == nil {
		t.Fatal("serving-stage credentials were available before the serving grant committed")
	}
	if !replacement {
		credentials, err := repository.PreparePostgresServingCredentials(
			ctx,
			ref,
			grantRevision,
			credentialScope,
			request.Observation.ObservedAt,
		)
		defer credentials.Candidate.Access.Clear()
		if err != nil || credentials.Request != credentialScope ||
			len(credentials.Candidate.Access.Credentials) != len(inputs.Access) ||
			credentials.Proof.Scope.AttemptID != ref.AttemptID ||
			credentials.Proof.Scope.GrantRevision >= grantRevision ||
			repository.ConfirmGrantReplay(ctx, credentials.Candidate.Access.Conditions) != nil {
			t.Fatalf(
				"current serving credential authority could not join exact original access and endpoint guards: %v",
				err,
			)
		}
	}
	foreign := credentialScope
	foreign.Observation.Candidate.Address = "172.20.2.4"
	if _, err := repository.PreparePostgresServingCredentials(ctx, ref, grantRevision, foreign, request.Observation.ObservedAt); err == nil {
		t.Fatal("serving credential authority accepted a substituted endpoint")
	}
	foreign = credentialScope
	foreign.EndpointProof.SHA256 = strings.Repeat("3", 64)
	if _, err := repository.PreparePostgresServingCredentials(ctx, ref, grantRevision, foreign, request.Observation.ObservedAt); err == nil {
		t.Fatal("serving credential authority accepted a substituted endpoint receipt")
	}
	wrong := request
	wrong.Observation.Candidate.Address = "172.20.2.4"
	if _, err := repository.PreparePostgresServingReceipt(ctx, ref, grantRevision, wrong, wrong.Observation.ObservedAt); err == nil {
		t.Fatal("serving verification accepted a different endpoint")
	}
	wrong = request
	wrong.Observation.PostmasterStartedAt = started.StartedAt.Add(-time.Second)
	if _, err := repository.PreparePostgresServingReceipt(ctx, ref, grantRevision, wrong, wrong.Observation.ObservedAt); err == nil {
		t.Fatal("serving verification accepted a mismatched process incarnation")
	}
	var report ledger.PreparedPostgresServingReceipt
	var dispatchRevision int64
	receiptBase := grantRevision
	if reprobe {
		receiptBase, request.Observation.ObservedAt = commitReplacementPostgresServingProbe(
			t,
			queue,
			repository,
			ref,
			credentialScope,
			commit,
		)
		at, replacement = request.Observation.ObservedAt, true
	} else if len(inputs.Access) > 0 {
		receiptBase = commitConnectedPostgresServingProof(t, queue, repository, ref, grantRevision, credentialScope, request, commit, len(inputs.Access))
		if len(terminalStore) > 0 {
			normal, err := repository.PreparePostgresServingReceipt(ctx, ref, receiptBase, request, request.Observation.ObservedAt)
			if err != nil || len(normal.Change.Mutations) == 0 {
				t.Fatalf("current Agent could not settle the connected serving proof: %v", err)
			}
			keyvalue.ClearMutationValues(normal.Change.Mutations)
			view, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, receiptBase)
			if err != nil {
				t.Fatal(err)
			}
			at = view.Attempt.Attempt.Deadline.Add(time.Second)
			request.Observation.ObservedAt = at
			replacePostgresFixtureExecutor(t, view, ref, commit)
			current, err := queue.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor)
			if err != nil {
				t.Fatal(err)
			}
			receiptBase, replacement = current.Work.ReadRevision, true
		}
	}
	if replacement {
		report, dispatchRevision, err = verifyReplacementPostgresServingReceipt(
			t,
			repository,
			ref,
			receiptBase,
			request,
		)
	} else {
		report, err = repository.PreparePostgresServingReceipt(ctx, ref, receiptBase, request, request.Observation.ObservedAt)
	}
	if err != nil || report.Receipt.Effect.Step != change.VerifyServing || len(report.Change.Mutations) == 0 {
		t.Fatalf("exact serving observation did not produce the native receipt: %#v, %v", report, err)
	}
	servingRevision := commit(report.Change)
	if dispatchRevision > 0 {
		executor := ref.Executor
		executor.Generation++
		replayed, err := repository.PrepareInterruptedPostgresServingReceipt(
			ctx,
			ref,
			servingRevision,
			executor,
			dispatchRevision,
			request,
			request.Observation.ObservedAt.Add(time.Second),
		)
		if err != nil || replayed.ReplayRevision != servingRevision || replayed.Receipt != report.Receipt ||
			len(replayed.Change.Mutations) != 0 {
			t.Fatalf("replacement serving report did not replay its exact persisted receipt: %v", err)
		}
		if _, err := repository.PrepareInterruptedPostgresServingReceipt(ctx, ref, servingRevision, executor, dispatchRevision+1,
			request, request.Observation.ObservedAt.Add(time.Second)); err == nil {
			t.Fatal("replacement serving replay accepted a different candidate dispatch")
		}
	}
	if _, err := repository.PreparePostgresServingCredentials(ctx, ref, servingRevision, credentialScope, request.Observation.ObservedAt); err == nil {
		t.Fatal("serving credential authority survived completion of its effect")
	}
	replayed, err := repository.PreparePostgresServingReceipt(
		ctx,
		ref,
		servingRevision,
		request,
		request.Observation.ObservedAt.Add(time.Second),
	)
	if err != nil || replayed.Receipt != report.Receipt || replayed.ReplayRevision != servingRevision ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("serving observation did not replay the exact committed receipt: %#v, %v", replayed, err)
	}
	view, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, servingRevision)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareSuccessfulPostgresRestore(ctx, view,
		environmentprojection.EnvironmentComposeProjection{}, workqueue.Change{}, at.Add(3*time.Second)); err == nil {
		t.Fatal("PostgreSQL serving receipt settled without a compiled desired and runtime publication")
	}
	verifyRestoredPostgresRuntimeRecord(t, repository, ref, servingRevision, request)
	if len(terminalStore) > 0 {
		view, err = queue.ReadResult(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, true)
		if err != nil || view.CurrentExecutor == replacement || !view.ActiveAttempt || !view.CanSettleResult() {
			t.Fatalf("executor lost verified serving settlement: %#v, %v", view, err)
		}
		verifyPostgresTerminalPublication(
			t,
			terminalStore[0].store,
			queue,
			repository,
			ref,
			view,
			report.Receipt,
			at.Add(3*time.Second),
			commit,
			terminalStore[0].checkRollback,
		)
		return
	}
	verifyRetainedPostgresSettlement(t, queue, repository, ref, commit, at.Add(3*time.Second))
}

func prepareReplacementPostgresServingGrant(t *testing.T, queue *workqueue.Repository, repository *ledger.Repository,
	ref ledger.AttemptRef, endpointRevision int64, at time.Time, commit func(...workqueue.Change) int64, reprobe bool,
) (ledger.PreparedGrant, error) {
	t.Helper()
	ctx := t.Context()
	replacement := ref.Executor
	replacement.Generation++
	if _, err := repository.PrepareInterruptedPostgresServingGrant(ctx, ref, endpointRevision, replacement, at, reprobe); err == nil {
		t.Fatal("an unregistered replacement could prepare a serving inspection")
	}
	view, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, endpointRevision)
	if err != nil {
		t.Fatal(err)
	}
	replacePostgresFixtureExecutor(t, view, ref, commit)
	view, err = queue.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.ReadInterruptedPostgresServingInspection(ctx, ref, view.Work.ReadRevision, replacement); err == nil {
		t.Fatal("replacement inspection opened before its grant committed")
	}
	if reprobe {
		if _, err := repository.PrepareInterruptedPostgresServingGrant(ctx, ref, view.Work.ReadRevision, replacement, at, false); err == nil {
			t.Fatal("an unsupported replacement started a connected serving probe")
		}
	}
	return repository.PrepareInterruptedPostgresServingGrant(ctx, ref, view.Work.ReadRevision, replacement, at, reprobe)
}

func verifyReplacementPostgresServingReceipt(
	t *testing.T,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	revision int64,
	request ledger.PostgresServingRequest,
) (ledger.PreparedPostgresServingReceipt, int64, error) {
	t.Helper()
	ctx := t.Context()
	replacement := ref.Executor
	replacement.Generation++
	inspection, err := repository.ReadInterruptedPostgresServingInspection(ctx, ref, revision, replacement)
	if err != nil || inspection.GrantRevision != request.GrantRevision ||
		inspection.Candidate != request.Observation.Candidate ||
		inspection.DispatchRevision <= 0 ||
		inspection.Forward.ID != ref.AttemptID ||
		inspection.Replacement != replacement {
		t.Fatalf("replacement did not reopen the exact accepted serving authority: %v", err)
	}
	if err := repository.ConfirmGrantReplay(ctx, inspection.Conditions); err != nil {
		t.Fatal(err)
	}
	replay, err := repository.PrepareInterruptedPostgresServingGrant(
		ctx,
		ref,
		revision,
		replacement,
		request.Observation.ObservedAt,
		false,
	)
	if err != nil || replay.ReplayRevision != request.GrantRevision || len(replay.Change.Mutations) != 0 {
		t.Fatalf("replacement serving grant was not an exact read-only replay: %v", err)
	}
	if _, err := repository.PreparePostgresServingReceipt(ctx, ref, revision, request, request.Observation.ObservedAt); err == nil {
		t.Fatal("superseded process retained its ordinary serving report authority")
	}
	wrong := request
	wrong.Observation.Candidate.Address = "172.20.2.4"
	if _, err := repository.PrepareInterruptedPostgresServingReceipt(ctx, ref, revision, replacement, inspection.DispatchRevision, wrong, wrong.Observation.ObservedAt); err == nil {
		t.Fatal("replacement inspection accepted a different endpoint")
	}
	prepared, err := repository.PrepareInterruptedPostgresServingReceipt(
		ctx,
		ref,
		revision,
		replacement,
		inspection.DispatchRevision,
		request,
		request.Observation.ObservedAt,
	)
	return prepared, inspection.DispatchRevision, err
}

func verifyRetainedPostgresSettlement(t *testing.T, queue *workqueue.Repository, repository *ledger.Repository,
	ref ledger.AttemptRef, commit func(...workqueue.Change) int64, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	previous, err := queue.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor)
	if err != nil {
		t.Fatal(err)
	}
	replacePostgresFixtureExecutor(t, previous, ref, commit)
	plain, err := queue.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareSuccessfulPostgresRestore(ctx, plain, environmentprojection.EnvironmentComposeProjection{}, workqueue.Change{}, at); err == nil ||
		!strings.Contains(err.Error(), "exact active attempt") {
		t.Fatalf("superseded executor without receipt authority reached publication: %v", err)
	}
	retained, err := queue.ReadResult(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, true)
	if err != nil || !retained.CanSettleResult() || retained.CurrentExecutor {
		t.Fatalf("retained result did not have settlement-only authority: %#v, %v", retained, err)
	}
	if _, err := repository.PrepareSuccessfulPostgresRestore(ctx, retained, environmentprojection.EnvironmentComposeProjection{}, workqueue.Change{}, at); err == nil ||
		!strings.Contains(err.Error(), "originally reviewed Blueprint head") {
		t.Fatalf("retained receipt did not reach the protected desired publication gate: %v", err)
	}
	if _, err := repository.PrepareInstanceGrant(ctx, ref, retained.Work.ReadRevision, 7, at); err == nil {
		t.Fatal("retained executor was granted another effect")
	}
}

func replacePostgresFixtureExecutor(t *testing.T, previous workqueue.ResumeView, ref ledger.AttemptRef,
	commit func(...workqueue.Change) int64,
) {
	t.Helper()
	replacement := ref.Executor
	replacement.Generation++
	raw, err := workqueue.EncodeExecutor(workqueue.ExecutorRecord{Identity: replacement, ProcessGeneration: [16]byte{2},
		Ready: true, Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
		Operations: []workexecution.Operation{workexecution.BackingChange}})
	if err != nil {
		t.Fatal(err)
	}
	executorKey := workqueue.ExecutorKey(replacement)
	commit(workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: executorKey, ModRevision: previous.ExecutorRevision}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: executorKey, Value: raw}},
	})
}

func verifyRestoredPostgresRuntimeRecord(
	t *testing.T,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	revision int64,
	request ledger.PostgresServingRequest,
) {
	t.Helper()
	ctx := t.Context()
	state, err := repository.Read(ctx, ref, revision)
	if err != nil {
		t.Fatal(err)
	}
	inputs, _, err := repository.ReadInstanceInputs(ctx, ref, revision)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, state.Plan)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.Compose)
	if err != nil {
		t.Fatal(err)
	}
	receipt := state.Cutover.Receipts[5]
	observed := request.Observation.ObservedAt
	started, finished := observed.Add(-time.Minute), observed.Add(time.Second)
	terminal := workexecution.Attempt{ID: ref.AttemptID, TaskID: ref.TaskID, WorkItemID: ref.WorkID,
		Executor: ref.Executor, Direction: workexecution.Forward, Number: 1, Input: state.Cutover.Plan,
		AssignedAt: started.Add(
			-time.Second,
		), StartedAt: &started, FinishedAt: &finished, Deadline: finished.Add(time.Hour),
		Outcome: workexecution.Succeeded, Result: &receipt.Proof}
	localImage := request.Observation.Candidate.Prepared.LocalImageID
	releaseDigest := strings.Repeat("d", 64)
	artifactDigest := sha256.Sum256(artifact)
	current := backingpostgresruntime.Record{
		EnvironmentID: state.Plan.Environment,
		ServiceID:     state.Plan.Service,
		Artifact:      artifact,
		LocalImageID:  localImage,
		ToolsImage:    runtime.Compose.Services[0].PostgresToolsImage,
		CatalogSHA256: releaseDigest,
		Restore: &environmentprojection.BackingRuntimeReceipt{
			ServiceID:            state.Plan.Service,
			ArtifactSHA256:       hex.EncodeToString(artifactDigest[:]),
			LocalImageID:         localImage,
			ManagedReleaseSHA256: releaseDigest,
			Adapter:              "postgres",
			Attempt:              terminal,
			Checkpoint: workexecution.Checkpoint{
				AttemptID:  ref.AttemptID,
				StageID:    ids.New(ids.KindStep),
				Sequence:   12,
				Evidence:   receipt.Proof,
				RecordedAt: observed,
			},
			RenderGeneration: runtime.RenderGeneration,
			AcknowledgedAt:   finished,
			Restore: &environmentprojection.BackingRestoreRuntimeReceipt{Plan: state.Plan, Cutover: state.Cutover,
				Witness: environmentprojection.BackingPostgresRestoreWitness{
					AttemptID:     ref.AttemptID,
					GrantRevision: request.GrantRevision,
					Observation:   request.Observation,
				}, ImageReference: runtime.ImageReference, Files: runtime.Files},
		},
	}
	encoded, err := backingpostgresruntime.Encode(current)
	if err != nil {
		t.Fatalf("current PostgreSQL authority rejected its genuine restore kind: %v", err)
	}
	decoded, err := backingpostgresruntime.Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	serving, _, err := backingpostgresruntime.Select(decoded)
	if err != nil || !proto.Equal(serving, runtime.Compose) {
		t.Fatalf("the standard PostgreSQL selector lost the restored artifact: %v", err)
	}
	current.Restore.Restore.Witness.Observation.ServerVersion = "16.14"
	if _, err := backingpostgresruntime.Encode(current); err == nil {
		t.Fatal("current PostgreSQL authority accepted substituted serving-health evidence")
	}
}
