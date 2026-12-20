package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresServingCredentialAuthority holds the reviewed current encrypted
// generations and their original private access proof. Its guards must be
// compared with the authenticated current executor session before delivery.
type PostgresServingCredentialAuthority struct {
	Candidate PostgresCandidateCredentialAuthority
	Proof     postgrescandidateaccess.Proof
	Request   postgrescandidateaccess.ServingRequest
}

func (repository *Repository) PreparePostgresServingCredentials(ctx context.Context, ref AttemptRef, revision int64,
	request postgrescandidateaccess.ServingRequest, at time.Time,
) (PostgresServingCredentialAuthority, error) {
	var zero PostgresServingCredentialAuthority
	if request.Validate() != nil || request.Replacement != (postgrescandidateaccess.ServingReplacement{}) {
		return zero, conflict("PostgreSQL serving credentials require an exact endpoint observation")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.state.Plan.Operation == change.ChangeRuntime {
		access, err := repository.readPostgresReplicationServingCredentials(ctx, ref, revision, loaded, request, at)
		if err != nil {
			return zero, err
		}
		return PostgresServingCredentialAuthority{
			Candidate: PostgresCandidateCredentialAuthority{Plan: loaded.state.Plan, Access: access},
			Request:   request,
		}, nil
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	pending := cutover.Pending
	if (plan.Mode != change.Direct && plan.Mode != change.Managed) ||
		(plan.Operation != change.RestoreInstance && plan.Operation != change.ReplaceWithDatabase) || pending == nil ||
		pending.Step != change.VerifyServing || len(cutover.Receipts) != 5 || pending.After != request.EndpointProof ||
		cutover.Receipts[4].Proof != request.EndpointProof || loaded.stateRevision != request.GrantRevision ||
		loaded.view.Checkpoint.Record == nil || request.Observation.ObservedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		request.Observation.ObservedAt.After(
			at,
		) || !request.Observation.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, conflict("PostgreSQL serving credentials are outside their active serving grant")
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, pending.Sequence, at)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(grant.Change.Mutations)
	defer clearInterruptedPostgresServingInputs(grant.Inputs)
	if grant.ReplayRevision != request.GrantRevision || grant.Effect != *pending || len(grant.Change.Mutations) != 0 {
		return zero, conflict("PostgreSQL serving credentials require the acknowledged serving grant")
	}
	endpoint, endpointGuards, err := repository.ReadVerifiedPostgresEndpoint(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if endpoint != request.Observation.Candidate {
		return zero, conflict("PostgreSQL serving credentials name a substituted replacement endpoint")
	}
	return repository.readPostgresServingCredentialAuthority(ctx, ref, loaded, grant.Inputs,
		request, grant.Change.Conditions, endpointGuards)
}

func (repository *Repository) readPostgresServingCredentialAuthority(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	inputs InstanceInputs,
	request postgrescandidateaccess.ServingRequest,
	guards ...[]keyvalue.Condition,
) (_ PostgresServingCredentialAuthority, resultErr error) {
	var zero PostgresServingCredentialAuthority
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	revision := loaded.view.Work.ReadRevision
	access, err := repository.readInstancePostgresProofAccess(ctx, plan, inputs, revision)
	if err != nil {
		return zero, err
	}
	defer func() {
		if resultErr != nil {
			access.Clear()
		}
	}()
	basis, proof, proofGuards, err := repository.readVerifiedPostgresCandidateBasis(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if proof.ConsumerCount != len(access.Consumers) || proof.CredentialsVerified != len(access.Credentials) {
		return zero, conflict("PostgreSQL serving credential closure differs from the original access verification")
	}
	access.Attempt, access.Effect, access.GrantRevision = loaded.view.Attempt.Attempt, cutover.Receipts[0].Effect, proof.Scope.GrantRevision
	access.Conditions, err = JoinPostgresCredentialReadConditions(append(guards, access.Conditions, proofGuards)...)
	if err != nil {
		return zero, err
	}
	basis.Plan, basis.Access = plan, access
	return PostgresServingCredentialAuthority{Candidate: basis, Proof: proof, Request: request}, nil
}

func (repository *Repository) readVerifiedPostgresCandidateBasis(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot,
) (PostgresCandidateCredentialAuthority, postgrescandidateaccess.Proof, []keyvalue.Condition, error) {
	var zero PostgresCandidateCredentialAuthority
	var noProof postgrescandidateaccess.Proof
	cutover := loaded.state.Cutover
	if len(cutover.Receipts) == 0 {
		return zero, noProof, nil, conflict(
			"PostgreSQL candidate authority requires a committed VerifyCandidate receipt",
		)
	}
	candidateReceipt := cutover.Receipts[0]
	keys := []string{GrantKey(ref.WorkID, 1), ReceiptKey(ref.WorkID, 1),
		CandidateLaunchKey(ref.WorkID) + "/postgres-recovery", postgresAccessProofKey(ref.WorkID),
		CandidateLaunchKey(ref.WorkID) + "/postgres-shutdown"}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, noProof, nil, err
	}
	defer keyvalue.ClearValues(values)
	grant, err := decode[storedGrant](grantKind, values[0], keys[0], revision)
	if err != nil || grant.Attempt != ref || grant.Effect != candidateReceipt.Effect ||
		grant.Effect.Step != change.VerifyCandidate {
		return zero, noProof, nil, conflict("PostgreSQL serving credentials have no original candidate grant")
	}
	receipt, err := decode[storedReceipt](receiptKind, values[1], keys[1], revision)
	if err != nil || receipt.Attempt != ref || receipt.Report.GrantRevision != values[0].ModRevision ||
		receipt.Report.Receipt != candidateReceipt || values[1].ModRevision <= values[0].ModRevision || values[1].ModRevision > loaded.stateRevision {
		return zero, noProof, nil, conflict("PostgreSQL serving credentials have no accepted candidate receipt")
	}
	if values[1].ModRevision == loaded.stateRevision {
		checkpoint := loaded.view.Checkpoint
		if len(cutover.Receipts) != 1 || cutover.Pending != nil || checkpoint.Record == nil ||
			checkpoint.Revision != loaded.stateRevision || checkpoint.Record.Sequence != 2 || checkpoint.Record.AttemptID != ref.AttemptID ||
			checkpoint.Record.StageID != stageID(loaded.view.Work.Task.Task, change.VerifyCandidate) ||
			checkpoint.Record.Evidence != evidence(values[1].Value, cutover.Plan) {
			return zero, noProof, nil, conflict(
				"PostgreSQL candidate receipt did not commit with its exact native checkpoint",
			)
		}
	}
	attempt := loaded.view.Attempt.Attempt
	recovery, err := readCandidateCheckpoint[executionplan.PostgresRecoveryObservation](
		values[2],
		keys[2],
		values[0].ModRevision,
		values[1].ModRevision-1,
	)
	if err != nil {
		return zero, noProof, nil, err
	}
	proof, err := readCandidateCheckpoint[postgrescandidateaccess.Proof](
		values[3],
		keys[3],
		values[2].ModRevision,
		values[1].ModRevision-1,
	)
	if err != nil {
		return zero, noProof, nil, err
	}
	shutdown, err := readCandidateCheckpoint[executionplan.PostgresShutdownObservation](
		values[4],
		keys[4],
		values[3].ModRevision,
		values[1].ModRevision-1,
	)
	if err != nil {
		return zero, noProof, nil, err
	}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return zero, noProof, nil, err
	}
	private := &agentpb.BackingChangePostgresAccessReviewRequest{
		Scope: &agentpb.BackingChangeLaunchRequest{
			Attempt:        wire,
			EffectSequence: 1,
			GrantRevision:  values[0].ModRevision,
			Action:         &agentpb.BackingChangeLaunchRequest_Lookup{Lookup: true},
		},
		CandidateContainerId: recovery.ContainerID, CandidateStartedAtUnixNano: recovery.StartedAt.UnixNano(),
	}
	if validatePostgresCandidateAccessProof(
		proof,
		private,
		loaded.state.Plan.RecoveryPoint,
		loaded.state.Plan.CandidateVolume,
	) != nil ||
		executionplan.ValidatePostgresShutdownObservation(
			shutdown,
			recovery,
			attempt.Deadline,
			attempt.Deadline,
		) != nil {
		return zero, noProof, nil, conflict(
			"PostgreSQL serving credentials differ from the original private candidate access proof",
		)
	}
	guards := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		guards[index] = keyvalue.Condition{Key: key, ModRevision: values[index].ModRevision}
	}
	return PostgresCandidateCredentialAuthority{
		Recovery:         recovery,
		RecoveryRevision: values[2].ModRevision,
	}, proof, guards, nil
}
