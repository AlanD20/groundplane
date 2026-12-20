package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ManagedInstanceRestoreReviewer selects the exact installed Managed mode at
// owner.ReadRevision and calls PlanManagedPostgresRestore with an isolated
// candidate. A nil result is reserved for an authoritatively Direct owner.
// Return read errors for uncertain mode or unavailable Managed topology.
// Any returned preparation transfers ownership of its runtime bytes.
type ManagedInstanceRestoreReviewer func(context.Context, backingrecords.BackupOwner, change.Plan, string, *PostgresRuntimeChangeSettings) (*ManagedPostgresRestoreReview, error)

func (service *InstanceRestoreReviewService) ConfigureManagedInstanceRestoreReview(
	review ManagedInstanceRestoreReviewer,
) error {
	if service == nil || service.managed != nil || review == nil {
		return errs.New(errs.KindInternal, "Managed PostgreSQL instance restore review configuration is invalid")
	}
	service.managed = review
	return nil
}

func (service *InstanceRestoreReviewService) reviewManagedInstanceRestore(
	ctx context.Context,
	selected backupplanning.InstanceRestoreSelection,
	draft change.Plan,
	candidateArtifact, runtimeInputID string,
	settings *PostgresRuntimeChangeSettings,
) (PreparedInstanceRestoreReview, bool, error) {
	var zero PreparedInstanceRestoreReview
	draft.Mode = change.Managed
	callbackDraft := draft
	callbackDraft.RestoreArtifact = cloneInstanceRestoreReference(draft.RestoreArtifact)
	review, err := service.managed(ctx, selected.Owner, callbackDraft, runtimeInputID, settings)
	if err != nil {
		if review != nil {
			clear(review.Preparation.RuntimeInput)
		}
		return zero, false, err
	}
	if review == nil {
		return zero, false, nil
	}
	if review.Preparation.Plan.CandidateInput.ID != runtimeInputID {
		clear(review.Preparation.RuntimeInput)
		return zero, true, invalidInstanceRestoreReview()
	}
	sealed, err := sealManagedInstanceRestoreReview(selected, draft, candidateArtifact, *review)
	if err != nil {
		clear(review.Preparation.RuntimeInput)
	}
	return sealed, true, err
}

func sealManagedInstanceRestoreReview(
	selected backupplanning.InstanceRestoreSelection,
	draft change.Plan,
	candidateArtifact string,
	review ManagedPostgresRestoreReview,
) (PreparedInstanceRestoreReview, error) {
	var zero PreparedInstanceRestoreReview
	prepared, owner := review.Preparation, selected.Owner
	plan := prepared.Plan
	if !matchesManagedInstanceReviewDraft(plan, draft, review.Installation) ||
		selected.Artifact.GetArchive().
			GetFormat() !=
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 ||
		!slices.ContainsFunc(review.Conditions, func(guard keyvalue.Condition) bool {
			return guard.Key == backingrecords.ManagedPostgresInstallationKey(owner.ProjectID) && !guard.Prefix &&
				guard.ModRevision > 0 && guard.ModRevision <= owner.ReadRevision
		}) {
		return zero, invalidInstanceRestoreReview()
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		prepared.Authority,
		prepared.AuthorityInput,
		prepared.Authority.HostID,
		prepared.RuntimeInput,
	)
	if err != nil {
		return zero, err
	}
	if runtime.GetCompose().GetArtifactId() != candidateArtifact ||
		runtime.GetCompose().GetAuthorizedVolumeDir() != owner.Environment.VolumeDir {
		return zero, invalidInstanceRestoreReview()
	}
	if plan.PriorAbsence != nil {
		missing, err := executionplan.OpenManagedPostgresPredecessorAbsenceFromVolumeDirectory(
			review.PriorAbsence, plan, prepared.Authority, owner.Environment.VolumeDir,
		)
		if err != nil || missing.Installation != review.Installation {
			return zero, invalidInstanceRestoreReview()
		}
	} else if len(review.PriorAbsence) != 0 {
		return zero, invalidInstanceRestoreReview()
	}
	guards, err := keyvalue.MergeExactGuards(slices.Clone(selected.Conditions), review.Conditions)
	if err != nil {
		return zero, err
	}
	planApproval, err := plan.Reference()
	if err != nil {
		return zero, err
	}
	approval, err := managedInstanceRestoreApproval(planApproval, prepared.AuthorityInput)
	if err != nil {
		return zero, err
	}
	summary := instanceRestoreReviewSummary(plan, approval, runtime.GetImageReference(), selected)
	summary.Config = review.Config
	return PreparedInstanceRestoreReview{Summary: summary,
		Plan: plan, Approval: approval, PriorAbsence: review.PriorAbsence, ManagedPlanApproval: planApproval,
		ManagedPreparation: &prepared, Conditions: guards}, nil
}

func matchesManagedInstanceReviewDraft(plan, draft change.Plan, installation workexecution.Input) bool {
	return plan.Validate() == nil &&
		(plan.PriorRuntime != nil && *plan.PriorRuntime == installation || plan.PriorAbsence != nil) &&
		plan.ID == draft.ID &&
		plan.BackingProject == draft.BackingProject &&
		plan.Environment == draft.Environment &&
		plan.Service == draft.Service &&
		plan.Operation == change.RestoreInstance &&
		plan.Mode == change.Managed &&
		!plan.Maintenance &&
		plan.RecoveryPoint == draft.RecoveryPoint &&
		*plan.RestoreArtifact == *draft.RestoreArtifact &&
		plan.Consumers == draft.Consumers &&
		plan.CandidateVolume == draft.CandidateVolume
}

func managedInstanceRestoreApproval(plan, endpoint workexecution.Input) (workexecution.Input, error) {
	if plan.Validate() != nil || endpoint.Validate() != nil || plan.ID != endpoint.ID || plan == endpoint {
		return workexecution.Input{}, invalidInstanceRestoreReview()
	}
	encoded, err := json.Marshal(struct {
		Plan     workexecution.Input `json:"plan"`
		Endpoint workexecution.Input `json:"endpoint"`
	}{Plan: plan, Endpoint: endpoint})
	if err != nil {
		return workexecution.Input{}, err
	}
	digest := sha256.Sum256(append([]byte("groundplane-managed-postgres-restore-approval-v1\n"), encoded...))
	return workexecution.Input{ID: plan.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}
