package backingchange

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// A replacement verifies the exact already-running process against the
// durable probe for the reviewed consumers retained on the candidate.
// This readback route carries no password authority.
func (repository *Repository) readInterruptedPostgresServingAccess(ctx context.Context, ref AttemptRef, loaded snapshot,
	inputs InstanceInputs, grantRevision int64, candidate executionplan.StartedBackingPostgresCandidate,
) ([]keyvalue.Condition, error) {
	if len(inputs.Access) == 0 {
		return nil, nil
	}
	if grantRevision <= 0 {
		return nil, conflict("interrupted PostgreSQL serving inspection requires its original consumer access grant")
	}
	revision := loaded.view.Work.ReadRevision
	access, err := repository.readInstancePostgresProofAccess(ctx, loaded.state.Plan, inputs, revision)
	if err != nil {
		return nil, err
	}
	defer access.Clear()
	_, original, basis, err := repository.readVerifiedPostgresCandidateBasis(ctx, ref, revision, loaded)
	if err != nil || original.ConsumerCount != len(access.Consumers) ||
		original.CredentialsVerified != len(access.Credentials) {
		return nil, conflict("interrupted PostgreSQL serving inspection differs from its reviewed credential scope")
	}
	key := postgresServingAccessProofKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	proof, err := readCandidateCheckpoint[storedPostgresServingAccessProof](rows[0], key, grantRevision, revision)
	process := workexecution.Input{ID: original.Scope.Review.ID, SHA256: proof.ProcessSHA256}
	matrix := workexecution.Input{ID: original.Scope.Review.ID, SHA256: proof.ChecksSHA256}
	if err != nil || proof.EndpointProof != loaded.state.Cutover.Receipts[4].Proof ||
		proof.Review != original.Scope.Review ||
		process.Validate() != nil ||
		matrix.Validate() != nil ||
		proof.CheckCount <= 0 ||
		!recordcodec.IsCanonicalUTC(proof.ObservedAt) ||
		loaded.view.Checkpoint.Record == nil ||
		proof.ObservedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) {
		return nil, conflict(
			"interrupted PostgreSQL serving inspection requires the original durable consumer access proof",
		)
	}
	probeGuards, err := repository.postgresServingAccessProofGuards(
		ctx,
		ref.WorkID,
		revision,
		grantRevision,
		rows[0].ModRevision,
		proof,
		candidate,
		loaded.view.Attempt.Attempt.Deadline,
	)
	if err != nil {
		return nil, err
	}
	return JoinPostgresCredentialReadConditions(access.Conditions, basis, probeGuards)
}
