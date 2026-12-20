package etcd

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func commitReplacementPostgresServingProbe(t *testing.T, queue *workqueue.Repository, repository *ledger.Repository,
	ref ledger.AttemptRef, request postgrescandidateaccess.ServingRequest, commit func(...workqueue.Change) int64,
) (int64, time.Time) {
	t.Helper()
	ctx := t.Context()
	view, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, request.GrantRevision)
	if err != nil {
		t.Fatal(err)
	}
	at := view.Attempt.Attempt.Deadline.Add(time.Second)
	replacement := ref.Executor
	replacement.Generation++
	qualify := repository.QualifyInterruptedPostgresCandidateForAgentUpdate
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, replacement, view.Work.ReadRevision, qualify); err != nil ||
		!eligible {
		t.Fatalf("the replacement could not update while the already observed endpoint awaits reading: %v", err)
	}
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, ref.Executor, view.Work.ReadRevision, qualify); err != nil ||
		eligible {
		t.Fatalf("the replaced process incorrectly qualified for the serving recovery update: %v", err)
	}
	if idle, err := queue.HostIdle(ctx, replacement.HostID, view.Work.ReadRevision); err != nil || idle {
		t.Fatalf("serving recovery qualification released the existing host hold: %v", err)
	}
	foreignView := view.Work
	foreignView.Task.Revision++
	if eligible, err := qualify(ctx, foreignView, view.Attempt.Attempt, replacement); err != nil || eligible {
		t.Fatalf("serving recovery qualification accepted a foreign Task revision: %v", err)
	}
	foreignAttempt := view.Attempt.Attempt
	changedStart := foreignAttempt.StartedAt.Add(time.Nanosecond)
	foreignAttempt.StartedAt = &changedStart
	if eligible, err := qualify(ctx, view.Work, foreignAttempt, replacement); err != nil || eligible {
		t.Fatalf("serving recovery qualification accepted a foreign attempt incarnation: %v", err)
	}
	retained, err := queue.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor)
	if err != nil || retained.Work.ReadRevision != view.Work.ReadRevision ||
		retained.Checkpoint.Revision != view.Checkpoint.Revision {
		t.Fatalf("qualification mutated recovery progress: %v", err)
	}
	foreignReplacement := replacement
	foreignReplacement.Generation++
	if eligible, err := qualify(ctx, view.Work, view.Attempt.Attempt, foreignReplacement); err != nil || eligible {
		t.Fatalf("serving recovery qualification accepted an unregistered replacement: %v", err)
	}
	if _, err := repository.PrepareInterruptedPostgresServingProbe(ctx, ref, view.Work.ReadRevision, foreignReplacement, at); err == nil {
		t.Fatal("foreign replacement obtained serving probe authority")
	}
	if _, err := repository.ReadInterruptedPostgresServingInspection(ctx, ref, view.Work.ReadRevision, replacement); err == nil {
		t.Fatal("receipt-only inspection bypassed the missing consumer check")
	}
	prepared, err := repository.PrepareInterruptedPostgresServingProbe(
		ctx,
		ref,
		view.Work.ReadRevision,
		replacement,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("prepare fresh probe for current replacement: %v", err)
	}
	probeRevision := commit(prepared.Change)
	inspection, expires, err := repository.ReadInterruptedPostgresServingProbe(
		ctx,
		ref,
		probeRevision,
		replacement,
		probeRevision,
		at,
	)
	if err != nil || inspection.Candidate != request.Observation.Candidate || !expires.Equal(prepared.ExpiresAt) {
		t.Fatalf("recovery probe did not bind its exact already running candidate: %v", err)
	}
	request.Observation.ObservedAt = at.Add(time.Second)
	request.Replacement = postgrescandidateaccess.ServingReplacement{
		Identity: replacement, AuthorizationRevision: probeRevision, ExpiresAt: expires,
	}
	if _, err := repository.PrepareInterruptedPostgresServingCredentials(ctx, ref, probeRevision, request, replacement, expires); err == nil {
		t.Fatal("expired replacement probe authorized credentials")
	}
	renewed, err := repository.PrepareInterruptedPostgresServingProbe(ctx, ref, probeRevision, replacement, expires)
	if err != nil || len(renewed.Change.Mutations) != 1 || !renewed.ExpiresAt.After(expires) {
		t.Fatalf("expired probe without a saved proof could not renew: %v", err)
	}
	probeRevision = commit(renewed.Change)
	observedAt := expires.Add(time.Second)
	if _, err := repository.PrepareInterruptedPostgresServingCredentials(ctx, ref, probeRevision, request, replacement, observedAt); err == nil {
		t.Fatal("renewing the probe restored authority to an expired revision")
	}
	request.Replacement.AuthorizationRevision, request.Replacement.ExpiresAt = probeRevision, renewed.ExpiresAt
	request.Observation.ObservedAt = observedAt
	foreign := request
	foreign.Observation.Candidate.Address = "172.20.2.4"
	if _, err := repository.PrepareInterruptedPostgresServingCredentials(ctx, ref, probeRevision, foreign,
		replacement, request.Observation.ObservedAt); err == nil {
		t.Fatal("replacement probe authorized a foreign endpoint")
	}
	credentials, err := repository.PrepareInterruptedPostgresServingCredentials(ctx, ref, probeRevision, request,
		replacement, request.Observation.ObservedAt)
	if err != nil || len(credentials.Candidate.Access.Credentials) != 2 {
		t.Fatalf("recovery proof lost reviewed encrypted Attach generations: %v", err)
	}
	defer credentials.Candidate.Access.Clear()
	targets, err := postgrescandidateaccess.ServingTargets(postgresRestoreFixtureReview(credentials.Candidate))
	if err != nil || len(targets) != 2 {
		t.Fatalf("replacement proof lost one consumer: %v", err)
	}
	digest, err := postgrescandidateaccess.ServingTargetsDigest(targets)
	if err != nil {
		t.Fatal(err)
	}
	observed := request.Observation
	observed.ObservedAt = observed.ObservedAt.Add(time.Second)
	proof := postgrescandidateaccess.ServingAccessProof{
		EndpointProof: request.EndpointProof,
		Review:        credentials.Proof.Scope.Review,
		Serving:       observed,
		ChecksSHA256:  digest,
		CheckCount:    len(targets),
	}
	session := []keyvalue.Condition{{Key: workqueue.ExecutorKey(replacement), ModRevision: view.ExecutorRevision}}
	checkpoint, err := repository.PrepareInterruptedPostgresServingAccessProof(ctx, ref, probeRevision, request,
		proof, replacement, session, observed.ObservedAt)
	if err != nil || len(checkpoint.Change.Mutations) != 1 {
		t.Fatalf("current replacement could not record its scoped proof: %v", err)
	}
	proofRevision := commit(checkpoint.Change)
	replay, err := repository.PrepareInterruptedPostgresServingAccessProof(ctx, ref, proofRevision, request,
		proof, replacement, session, observed.ObservedAt)
	if err != nil || replay.ReplayRevision != proofRevision || len(replay.Change.Mutations) != 0 {
		t.Fatalf("lost replacement proof acknowledgement did not replay immutably: %v", err)
	}
	if _, err := repository.PrepareInterruptedPostgresServingCredentials(ctx, ref, proofRevision, request,
		replacement, observed.ObservedAt); err == nil {
		t.Fatal("replacement credential delivery remained open after the proof")
	}
	return proofRevision, observed.ObservedAt
}

func commitConnectedPostgresServingProof(
	t *testing.T,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	grantRevision int64,
	scope postgrescandidateaccess.ServingRequest,
	report ledger.PostgresServingRequest,
	commit func(...workqueue.Change) int64,
	expected int,
) int64 {
	t.Helper()
	ctx := t.Context()
	at := report.Observation.ObservedAt
	if _, err := repository.PreparePostgresServingReceipt(ctx, ref, grantRevision, report, at); err == nil {
		t.Fatal("serving receipt completed without the protected probe for both current credentials")
	}
	credentials, err := repository.PreparePostgresServingCredentials(ctx, ref, grantRevision, scope, at)
	if err != nil {
		t.Fatal(err)
	}
	defer credentials.Candidate.Access.Clear()
	review := postgresRestoreFixtureReview(credentials.Candidate)
	approved := credentials.Proof.Scope.Review
	refreshed, err := postgrescandidateaccess.CaptureReview(approved.ID, review)
	if err != nil || refreshed != approved || len(review.Credentials) != expected || len(review.Consumers) != expected {
		t.Fatalf("serving credential review lost one of its %d exact private owners: %v", expected, err)
	}
	targets, err := postgrescandidateaccess.ServingTargets(review)
	if err != nil || len(targets) != expected {
		t.Fatalf("serving matrix lacked %d independent probe targets: %v", expected, err)
	}
	seen := make(map[string]bool, expected)
	for _, target := range targets {
		if seen[target.Generation.AttachID] {
			t.Fatal("serving matrix repeated a private credential owner")
		}
		seen[target.Generation.AttachID] = true
	}
	matrix, err := postgrescandidateaccess.ServingTargetsDigest(targets)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := hex.DecodeString(matrix)
	if err != nil {
		t.Fatal(err)
	}
	view, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, grantRevision)
	if err != nil || !view.CurrentExecutor || !view.ActiveAttempt {
		t.Fatalf("protected serving proof lacked current native executor: %v", err)
	}
	attempt := view.Attempt.Attempt
	wireAttempt, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	wire := &agentpb.BackingChangePostgresServingAccessProof{
		Scope: &agentpb.BackingChangePostgresServingAccessScope{
			Observed: &agentpb.BackingChangePostgresServingReport{
				Attempt:       wireAttempt,
				GrantRevision: scope.GrantRevision,
				Started: executionplan.EncodeStartedBackingPostgresCandidate(
					scope.Observation.Candidate,
				),
				ServerVersion:               scope.Observation.ServerVersion,
				PostmasterStartedAtUnixNano: scope.Observation.PostmasterStartedAt.UnixNano(),
				ObservedAtUnixNano:          scope.Observation.ObservedAt.UnixNano(),
			},
			EndpointProof: postgrescandidateaccess.EncodeServingReference(scope.EndpointProof),
		},
		Review: postgrescandidateaccess.EncodeServingReference(approved), ReobservedAtUnixNano: at.UnixNano(),
		ChecksSha256: digest, CheckCount: uint32(len(targets)),
	}
	selected, proof, err := postgrescandidateaccess.OpenServingAccessProof(wire)
	if err != nil || selected != scope || proof.Review != approved {
		t.Fatalf("typed proof transport changed its reviewed authority: %v", err)
	}
	foreign := proof
	foreign.EndpointProof.SHA256 = strings.Repeat("a", 64)
	if _, err := repository.PreparePostgresServingAccessProof(ctx, ref, grantRevision, selected, foreign,
		credentials.Candidate.Access.Conditions, at, attempt.Deadline); err == nil {
		t.Fatal("substituted endpoint proof passed protected serving checkpoint")
	}
	prepared, err := repository.PreparePostgresServingAccessProof(ctx, ref, grantRevision, selected, proof,
		credentials.Candidate.Access.Conditions, at, attempt.Deadline)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("could not write exact protected proof for both consumers: %v", err)
	}
	proofRevision := commit(prepared.Change)
	changed := proto.CloneOf(wire)
	changed.CheckCount--
	_, partial, err := postgrescandidateaccess.OpenServingAccessProof(changed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PreparePostgresServingAccessProof(ctx, ref, proofRevision, selected, partial,
		credentials.Candidate.Access.Conditions, at, attempt.Deadline); err == nil {
		t.Fatal("partial consumer check matrix overwrote an exact durable proof")
	}
	return proofRevision
}
