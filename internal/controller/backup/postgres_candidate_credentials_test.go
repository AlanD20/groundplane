package backup

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	changes "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestPostgresCandidateCredentialAuthoritySelectsOnlyCurrentOwnerGeneration(t *testing.T) {
	input := func(fill string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(fill, 64)}
	}
	artifact, absence := input("a"), input("b")
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Operation: backingchange.RestoreInstance, Mode: backingchange.Direct, Maintenance: true,
		RecoveryPoint: ids.New(ids.KindRecoveryPoint), PriorAbsence: &absence, RestoreArtifact: &artifact,
		CandidateVolume: ids.New(ids.KindVolume), CandidateInput: input("c"), Consumers: input("d")}
	planRef, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := (backingchange.Cutover{Plan: planRef}).Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now().UTC()
	attempt := workexecution.Attempt{ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask),
		WorkItemID: ids.New(
			ids.KindWorkItem,
		), Number: 1, Executor: workexecution.Identity{Executor: workexecution.Agent,
			HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1},
		Direction: workexecution.Forward, Input: planRef, AssignedAt: started, StartedAt: &started, Deadline: started.Add(time.Minute)}
	attachID, aliasID := ids.New(ids.KindAttach), ids.New(ids.KindAttach)
	facts, err := attachments.NewAttachEncryptedFacts(
		attachID,
		1,
		"age-x25519",
		"sha256",
		[]byte("private-credential-fixture"),
	)
	if err != nil {
		t.Fatal(err)
	}
	owner := attachments.Record{ID: attachID, Name: "app-db", CredentialAttachID: attachID,
		EnvironmentID: ids.New(
			ids.KindEnvironment,
		), BackingProjectID: plan.BackingProject, BackingEnvironmentID: plan.Environment,
		BackingServiceID: plan.Service, BackingNetworkID: ids.New(ids.KindNetwork), ServiceID: ids.New(ids.KindService),
		Status: core.AttachReady, Operation: attachments.AttachOperationProvision, TaskID: attempt.TaskID, CreatedAt: started,
		FactSets: []attachments.FactSetMetadata{
			{Facts: []attachments.FactDefinition{{Key: "pg_PASSWORD", Secret: true}}},
		}}
	const readRevision = 24
	consumers := []backupplanning.InstanceRestoreConsumer{
		{AttachID: attachID, CredentialAttachID: attachID}, {AttachID: aliasID, CredentialAttachID: attachID},
	}
	slices.SortFunc(
		consumers,
		func(a, b backupplanning.InstanceRestoreConsumer) int { return strings.Compare(a.AttachID, b.AttachID) },
	)
	authority := changes.PostgresCandidateCredentialAuthority{Plan: plan, RecoveryRevision: 23,
		Recovery: executionplan.PostgresRecoveryObservation{ContainerID: strings.Repeat("e", 64), StartedAt: started},
		Access: changes.PostgresCandidateAccess{Attempt: attempt, Effect: *cutover.Pending, GrantRevision: 20,
			Consumers: consumers, Credentials: []changes.PostgresCandidateCredential{{
				Owner: keyvalue.Versioned[attachments.Record]{Record: owner, Revision: 7, ReadRevision: readRevision},
				Facts: keyvalue.Versioned[attachments.EncryptedFacts]{
					Record:       facts,
					Revision:     11,
					ReadRevision: readRevision,
				},
			}}}}
	tail := strings.TrimPrefix(attachID, "att_")[10:16]
	identity := "api_" + strings.ToLower(tail)
	resolve := postgresCandidateIdentityStub(func(_ context.Context, selected keyvalue.Versioned[attachments.Record],
		envelope attachments.EncryptedFacts, consume func(backupplanning.BackupDatabaseIdentity) error,
	) error {
		if selected.Record.ID != attachID || envelope.CiphertextSHA256 != facts.CiphertextSHA256 {
			t.Fatal("review opened an envelope outside the current owner generation")
		}
		return consume(backupplanning.BackupDatabaseIdentity{Database: identity, Role: identity})
	})
	captured, err := projectPostgresCandidateCredentials(t.Context(), resolve, authority, readRevision)
	if err != nil {
		t.Fatal(err)
	}
	if len(captured.review.Review.Credentials) != 1 || len(captured.review.Review.Consumers) != 2 {
		t.Fatal("review gave the alias a separate credential")
	}
	scope := captured.review.Scope
	generation := captured.review.Review.Credentials[0].Generation
	slot, err := captured.slot(scope, generation)
	if err != nil || slot.FactKey != "pg_PASSWORD" || slot.OwnerRevision != 7 || slot.ReadRevision != readRevision ||
		slot.Generation.Revision != 11 || slot.Generation.AttachID != attachID {
		t.Fatalf("slot did not select the current protected source: %#v %v", slot, err)
	}
	raw, err := json.Marshal(captured.review)
	if err != nil || strings.Contains(string(raw), base64.StdEncoding.EncodeToString(facts.Ciphertext)) {
		t.Fatal("review exposed private credential bytes")
	}
	for _, invalid := range []struct {
		owner  string
		rev    int64
		digest string
	}{
		{aliasID, generation.Revision, generation.CiphertextSHA256},
		{attachID, generation.Revision - 1, generation.CiphertextSHA256},
		{attachID, generation.Revision, strings.Repeat("f", 64)},
	} {
		changed := generation
		changed.AttachID, changed.Revision, changed.CiphertextSHA256 = invalid.owner, invalid.rev, invalid.digest
		if _, err := captured.slot(scope, changed); err == nil {
			t.Fatal("slot selected a substituted credential generation")
		}
	}
	scope.ContainerStartedAtUnixNano++
	if _, err := captured.slot(scope, generation); err == nil {
		t.Fatal("slot selected a password for a different candidate process")
	}

	replication := authority
	replication.Recovery, replication.RecoveryRevision = executionplan.PostgresRecoveryObservation{}, 0
	replication.Plan.Operation = backingchange.ChangeRuntime
	replication.Plan.PriorRuntime, replication.Plan.PriorVolume = &absence, ids.New(ids.KindVolume)
	replication.Plan.PriorAbsence, replication.Plan.RestoreArtifact, replication.Plan.RecoveryPoint = nil, nil, ""
	runtimePlan, err := replication.Plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	replication.Access.Attempt.Input = runtimePlan
	replication.Access.Effect.Plan = runtimePlan
	replication.Access.Effect.Step = backingchange.VerifyServing
	replication.Access.Effect.Sequence = 6
	serving := changes.PostgresServingCredentialAuthority{Candidate: replication,
		Request: postgrescandidateaccess.ServingRequest{GrantRevision: replication.Access.GrantRevision}}
	runtimeReview, err := projectPostgresServingCredentials(t.Context(), resolve, serving, readRevision)
	if err != nil || runtimeReview.review.Closure != plan.Consumers || runtimeReview.reference.ID != runtimePlan.ID ||
		len(
			runtimeReview.review.Credentials,
		) != 1 || len(runtimeReview.review.Consumers) != 2 || runtimeReview.ownerRevisions[generation] != 7 {
		t.Fatalf("replicated serving review lost exact Attach generations: %v", err)
	}
	forgedGeneration := generation
	forgedGeneration.CiphertextSHA256 = strings.Repeat("f", 64)
	if runtimeReview.ownerRevisions[forgedGeneration] != 0 {
		t.Fatal("replicated serving review gave authority to a substituted generation")
	}
	serving.Request.GrantRevision++
	if _, err := projectPostgresServingCredentials(t.Context(), resolve, serving, readRevision); err == nil {
		t.Fatal("replicated serving review accepted a different grant")
	}
}

type postgresCandidateIdentityStub func(context.Context, keyvalue.Versioned[attachments.Record], attachments.EncryptedFacts,
	func(backupplanning.BackupDatabaseIdentity) error) error

func (stub postgresCandidateIdentityStub) ResolveBackupIdentity(
	ctx context.Context,
	record keyvalue.Versioned[attachments.Record],
	facts attachments.EncryptedFacts,
	consume func(backupplanning.BackupDatabaseIdentity) error,
) error {
	return stub(ctx, record, facts, consume)
}
