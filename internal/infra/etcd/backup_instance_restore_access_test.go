package etcd

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func verifyPostgresAccessCheckpoint(
	t *testing.T,
	ledger *changeledger.Repository,
	ref changeledger.AttemptRef,
	launch *agentpb.BackingChangeLaunchRequest,
	plan backingchange.Plan,
	recovery executionplan.PostgresRecoveryObservation,
	revision int64,
	at time.Time,
	commit func(...workqueue.Change) int64,
) int64 {
	t.Helper()
	ctx := t.Context()
	if _, err := ledger.PreparePostgresShutdown(ctx, ref, revision, launch, nil, at); err == nil {
		t.Fatal("candidate shutdown was available before recording access verification")
	}
	candidate := &agentpb.BackingChangePostgresAccessReviewRequest{
		Scope:                      launch,
		CandidateContainerId:       recovery.ContainerID,
		CandidateStartedAtUnixNano: recovery.StartedAt.UnixNano(),
	}
	lookup := &agentpb.BackingChangePostgresAccessProofRequest{Candidate: candidate,
		Action: &agentpb.BackingChangePostgresAccessProofRequest_Lookup{Lookup: true}}
	initial, err := ledger.PreparePostgresCandidateAccessProof(ctx, ref, revision, lookup, nil, at)
	if err != nil || initial.Observation != nil || initial.ReplayRevision != 0 {
		t.Fatalf("access proof was not initially absent: %v", err)
	}
	private, err := ledger.PreparePostgresCandidateCredentialAuthority(ctx, ref, revision, launch, at)
	defer private.Access.Clear()
	if err != nil || len(private.Access.Conditions) <= 16 ||
		ledger.ConfirmGrantReplay(ctx, private.Access.Conditions) != nil {
		t.Fatalf("private credential authority could not join full native and shutdown comparisons: %v", err)
	}
	planRef, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	proof := postgrescandidateaccess.Proof{
		Scope: postgrescandidateaccess.Scope{TaskID: ref.TaskID, AttemptID: ref.AttemptID,
			HostID: ref.Executor.HostID, PointID: plan.RecoveryPoint, VolumeID: plan.CandidateVolume,
			ContainerID: recovery.ContainerID, ContainerStartedAtUnixNano: recovery.StartedAt.UnixNano(),
			GrantRevision: launch.GetGrantRevision(), Plan: planRef,
			Review: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}},
		CatalogSHA256: strings.Repeat("a", 64),
	}
	if len(private.Access.Consumers) != 0 {
		review := postgresRestoreFixtureReview(private)
		attempt := private.Access.Attempt
		id := ids.DeriveAt(ids.KindPlan, attempt.AssignedAt, attempt.ID, "postgres-candidate-access-review")
		proof.Scope.Review, err = postgrescandidateaccess.CaptureReview(id, review)
		if err != nil {
			t.Fatal(err)
		}
		proof.ConsumerCount, proof.CredentialsVerified = len(review.Consumers), len(review.Credentials)
	}
	record := func(observed postgrescandidateaccess.Proof) *agentpb.BackingChangePostgresAccessProofRequest {
		t.Helper()
		raw, err := postgrescandidateaccess.EncodeProof(observed, candidate)
		if err != nil {
			t.Fatal(err)
		}
		return &agentpb.BackingChangePostgresAccessProofRequest{Candidate: candidate,
			Action: &agentpb.BackingChangePostgresAccessProofRequest_Record{Record: raw}}
	}
	grant, err := ledger.PreparePostgresCandidateAccessProof(ctx, ref, revision, record(proof), &proof, at)
	if err != nil || len(grant.Change.Mutations) != 1 {
		t.Fatalf("could not record access proof: %v", err)
	}
	committed := commit(grant.Change)
	again, err := ledger.PreparePostgresCandidateAccessProof(ctx, ref, committed, lookup, nil, at)
	if err != nil || again.Observation == nil || *again.Observation != proof || again.ReplayRevision != committed {
		t.Fatalf("lost access ACK did not recover exact proof: %v", err)
	}
	if err := ledger.ConfirmGrantReplay(ctx, initial.Change.Conditions); err == nil {
		t.Fatal("proof absence remained authorized after publication")
	}
	changed := proof
	changed.CatalogSHA256 = strings.Repeat("b", 64)
	if _, err := ledger.PreparePostgresCandidateAccessProof(ctx, ref, committed, record(changed), &changed, at); err == nil {
		t.Fatal("a replacement proof overwrote the recorded access result")
	}
	return committed
}

func postgresRestoreFixtureReview(
	private changeledger.PostgresCandidateCredentialAuthority,
) postgrescandidateaccess.Review {
	review := postgrescandidateaccess.Review{Closure: private.Plan.Consumers}
	for _, consumer := range private.Access.Consumers {
		review.Consumers = append(review.Consumers, postgrescandidateaccess.Consumer{
			AttachID: consumer.AttachID, CredentialAttachID: consumer.CredentialAttachID,
		})
	}
	for _, credential := range private.Access.Credentials {
		id := credential.Owner.Record.ID
		role := credential.Owner.Record.Name + "_" + strings.ToLower(strings.TrimPrefix(id, "att_")[10:16])
		review.Credentials = append(review.Credentials, postgrescandidateaccess.Credential{
			Generation: postgrescandidateaccess.Generation{AttachID: id, Revision: credential.Facts.Revision,
				CiphertextSHA256: credential.Facts.Record.CiphertextSHA256},
			Role: role, Database: role, GrantAttachIDs: credential.Owner.Record.GrantAttachIDs,
		})
	}
	return review
}
