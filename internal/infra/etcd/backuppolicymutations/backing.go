package backuppolicymutations

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsources"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareBackingBackupPolicyReplacement derives the Environment and sole source
// from the Backing Service. A missing source is first published in the policy
// transaction, along with its indexes and exact response replay marker.
func (repository *Repository) PrepareBackingBackupPolicyReplacement(
	ctx context.Context, projectID string, input backuppolicy.BackupPolicyReplacementInput,
) (PreparedBackupPolicyReplacement, error) {
	if input.EnvironmentID != "" || len(input.Sources) != 0 {
		return PreparedBackupPolicyReplacement{}, errs.New(errs.KindValidationFailed,
			"backing service backup policy supplies its own Environment and source")
	}
	configured := input.Enabled || input.Frequency != "" || input.Keep != 0 || input.Encryption != "" ||
		input.ConnectorID != ""
	if configured && input.Encryption != "age" {
		return PreparedBackupPolicyReplacement{}, errs.New(errs.KindValidationFailed,
			"instance backups require age encryption")
	}
	now := repository.now().UTC()
	var backing backingPolicyReplacement
	if configured {
		instance, err := backupsources.PrepareInstanceSource(ctx, repository.store, projectID, 0, now)
		if err != nil {
			return PreparedBackupPolicyReplacement{}, err
		}
		backing = backingPolicyReplacement{owner: instance.Owner, instance: &instance}
		input.Sources = []backuppolicy.BackupPolicySourceSelection{{
			Kind: core.BackupSourceInstance, TargetID: instance.Source.TargetID,
		}}
	} else {
		ownerRepository, err := backingservices.NewRepository(repository.store)
		if err != nil {
			return PreparedBackupPolicyReplacement{}, err
		}
		owner, err := ownerRepository.ReadBackupOwner(ctx, projectID, 0)
		if err != nil {
			return PreparedBackupPolicyReplacement{}, err
		}
		backing.owner = owner
	}
	keepCandidate := false
	defer func() {
		if backing.instance != nil && !keepCandidate {
			keyvalue.ClearMutationValues(backing.instance.Mutations)
		}
	}()
	input.EnvironmentID = backing.owner.EnvironmentID
	if err := backuppolicy.ValidateBackingReplacementInput(ctx, input, backing.owner.ServiceID); err != nil {
		return PreparedBackupPolicyReplacement{}, err
	}
	candidate, keyFound, err := repository.loadBackupPolicyReplacementBase(ctx, input, backing.owner.Project,
		now, backing.owner.ReadRevision)
	if err != nil {
		return PreparedBackupPolicyReplacement{}, err
	}
	defer func() {
		if candidate.ExistingKey != nil && !keepCandidate {
			clear(candidate.ExistingKey.Encrypted.Ciphertext)
		}
	}()
	candidate.backing = &backing
	candidate.Sources = nil
	if backing.instance != nil {
		candidate.Replacement.SourceIDs[0] = backing.instance.Source.ID
	}
	prepared, err := repository.finishBackupPolicyPreparation(ctx, candidate, now, keyFound)
	if err != nil {
		return PreparedBackupPolicyReplacement{}, err
	}
	keepCandidate = true
	return prepared, nil
}

func policyHierarchyDeletionConditions(environmentID string, project hierarchy.ProjectRecord) []keyvalue.Condition {
	conditions := []keyvalue.Condition{{
		Key: deletions.TombstoneKey(string(deletions.DeletionTargetEnvironment), environmentID),
	}}
	if project.Kind == hierarchy.ProjectKindBacking {
		return append(
			conditions,
			keyvalue.Condition{Key: deletions.TombstoneKey(deletions.BackingServiceTombstoneKind, project.ID)},
		)
	}
	return append(conditions,
		keyvalue.Condition{Key: deletions.TombstoneKey(string(deletions.DeletionTargetProject), project.ID)},
		keyvalue.Condition{Key: deletions.TombstoneKey(string(deletions.DeletionTargetTenant), project.TenantID)},
	)
}

func (plan *backupPolicyReplacementPlan) appendBackingAuthority(candidate ReplacementCandidate) error {
	backing := candidate.backing
	guards := backing.owner.Conditions
	if backing.instance != nil {
		guards = backing.instance.Conditions
	}
	conditions, err := keyvalue.MergeExactGuards(plan.conditions, guards)
	if err != nil {
		return err
	}
	for _, condition := range conditions[len(plan.conditions):] {
		plan.evidence = append(plan.evidence, BackupPolicyReplacementCompare{
			Kind: backupPolicyCompareBackingOwner, ID: backing.owner.ServiceID, ExpectedRevision: condition.ModRevision,
		})
	}
	plan.conditions = conditions
	if backing.instance != nil {
		for _, mutation := range backing.instance.Mutations {
			mutation.Value = slices.Clone(mutation.Value)
			plan.mutations = append(plan.mutations, mutation)
		}
	}
	epoch, err := backupruntime.EncodeEnvironmentMutationEpochRecord(candidate.MutationEpoch.Record)
	if err != nil {
		return err
	}
	environmentID := candidate.Environment.Record.ID
	epochKey := hierarchy.EnvironmentMutationEpochKey(environmentID)
	plan.compare(backupPolicyCompareMutationEpoch, environmentID, epochKey, candidate.MutationEpoch.Revision)
	plan.mutations = append(plan.mutations, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: epochKey, Value: epoch})
	return nil
}
