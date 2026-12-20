package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) PreparePostgresLogicalCandidateAccess(ctx context.Context,
	ref AttemptRef, revision, grantRevision int64, at time.Time,
) (PostgresCandidateAccess, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}
	plan := loaded.state.Plan
	if grantRevision <= 0 || plan.Operation != change.ReplaceWithDatabase || plan.RestoreArtifact == nil {
		return PostgresCandidateAccess{}, conflict("logical restoration requires an acknowledged candidate grant")
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, 1, at)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}
	defer keyvalue.ClearMutationValues(grant.Change.Mutations)
	if grant.ReplayRevision != grantRevision || grant.Effect.Step != change.VerifyCandidate ||
		len(grant.Change.Mutations) != 0 {
		return PostgresCandidateAccess{}, conflict("logical candidate grant or reviewed access changed")
	}
	access, err := repository.readInstancePostgresProofAccess(ctx, plan, grant.Inputs, revision)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}
	access.Conditions, err = keyvalue.MergeExactGuards(grant.Change.Conditions, access.Conditions)
	if err != nil {
		access.Clear()
		return PostgresCandidateAccess{}, err
	}
	access.Attempt, access.Effect, access.GrantRevision = loaded.view.Attempt.Attempt, grant.Effect, grantRevision
	return access, nil
}

func (repository *Repository) readInstancePostgresProofAccess(ctx context.Context, plan change.Plan,
	inputs InstanceInputs, revision int64,
) (PostgresCandidateAccess, error) {
	if plan.Operation != change.ReplaceWithDatabase {
		return repository.readPostgresCandidateAccess(ctx, plan, inputs.Access, revision)
	}
	if plan.RestoreArtifact == nil || len(inputs.Access) > backupruntime.MaxDatabaseRestoreConsumers {
		return PostgresCandidateAccess{}, conflict(
			"logical PostgreSQL access requires the approved recovery artifact and consumer closure",
		)
	}
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(inputs.Artifact, *plan.RestoreArtifact)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}
	if err := executionplan.ValidateBackupInstanceRestoreArtifactForPlan(plan, artifact); err != nil {
		return PostgresCandidateAccess{}, err
	}
	access, err := repository.readReviewedPostgresCandidateAccess(ctx, plan, inputs.Access, revision)
	if err != nil {
		return PostgresCandidateAccess{}, err
	}

	logical := artifact.GetPostgresLogicalReplacement()
	retained := logical.GetRetainedConsumerAttachIds()
	retainedIDs := make(map[string]bool, len(retained))
	for _, id := range retained {
		retainedIDs[id] = true
	}
	consumers := slices.DeleteFunc(
		slices.Clone(access.Consumers),
		func(consumer backupplanning.InstanceRestoreConsumer) bool {
			return !retainedIDs[consumer.AttachID]
		},
	)
	if len(consumers) != len(retained) {
		access.Clear()
		return PostgresCandidateAccess{}, conflict("logical candidate is missing reviewed consumers")
	}
	roles := make(map[string]bool, len(consumers))
	for _, consumer := range consumers {
		roles[consumer.CredentialAttachID] = true
	}
	access.Credentials = slices.DeleteFunc(access.Credentials, func(credential PostgresCandidateCredential) bool {
		if roles[credential.Owner.Record.ID] {
			return false
		}
		clear(credential.Facts.Record.Ciphertext)
		return true
	})
	if len(access.Credentials) != len(roles) {
		access.Clear()
		return PostgresCandidateAccess{}, conflict("logical candidate is missing reviewed credential generations")
	}
	for index := range access.Credentials {
		credential := &access.Credentials[index]
		credential.Grants = slices.DeleteFunc(
			credential.Grants,
			func(grant keyvalue.Versioned[attachments.Record]) bool {
				return !retainedIDs[grant.Record.ID]
			},
		)
	}
	access.Consumers = consumers
	access.LogicalOwnerRole = logical.GetDatabaseRole()
	return access, nil
}
