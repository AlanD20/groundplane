package backingservices

import (
	"context"
	"path/filepath"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ConfigureManagedDatabaseReplacementReview reuses the acknowledged runtime
// compiler. It runs only after a positively identified Managed catalog.
func (service *DatabaseReplacementReviewService) ConfigureManagedDatabaseReplacementReview(
	review ManagedInstanceRestoreReviewer,
) error {
	if service == nil || service.managed != nil || review == nil {
		return errs.New(errs.KindInternal, "Managed PostgreSQL database replacement review configuration is invalid")
	}
	service.managed = review
	return nil
}

func (service *DatabaseReplacementReviewService) reviewManagedDatabaseReplacement(
	ctx context.Context,
	selected backupplanning.DatabaseReplacementSelection,
	reviewID, volumeID string,
	artifact *agentpb.BackupInstanceRestoreArtifact,
	artifactRef, consumers, exclusions workexecution.Input,
	affected []InstanceRestoreAffectedConsumer,
	scopes []workexecution.Scope,
	claims []workexecution.Claim,
) (PreparedDatabaseReplacementReview, error) {
	var zero PreparedDatabaseReplacementReview
	owner, catalog := selected.Backing, selected.Postgres.Target
	installed := catalog.Managed
	topology := installed.Topology
	if service.managed == nil {
		return zero, errs.New(
			errs.KindRequestUnavailable,
			"Managed PostgreSQL database replacement review is unavailable",
		)
	}
	volumeRoot := filepath.Dir(filepath.Dir(filepath.Dir(owner.Environment.VolumeDir)))
	if catalog.Validate(volumeRoot) != nil || installed.InstallationRevision > owner.ReadRevision ||
		selected.Inventory.Managed != installed || topology.HostID != selected.Primary.HostID ||
		topology.Primary.ContainerID != selected.Primary.ContainerID || !topology.Primary.StartedAt.Equal(selected.Primary.StartedAt) ||
		topology.PrimaryStorage != selected.Postgres.Storage || catalog.Predecessor.AuthorizedVolumeDirectory != owner.Environment.VolumeDir {
		return zero, invalidDatabaseReplacementReview()
	}
	at, err := ids.Timestamp(ids.KindPlan, reviewID)
	if err != nil {
		return zero, err
	}
	draft := change.Plan{
		ID:              reviewID,
		BackingProject:  owner.ProjectID,
		Environment:     owner.EnvironmentID,
		Service:         owner.ServiceID,
		Operation:       change.ReplaceWithDatabase,
		Mode:            change.Managed,
		RecoveryPoint:   selected.Point.Record.ID,
		RestoreArtifact: &artifactRef,
		Database:        selected.Database.Database,
		Consumers:       consumers,
		CandidateVolume: volumeID,
		PriorRuntime: cloneInstanceRestoreReference(
			&installed.InstallationReference,
		),
		PriorVolume:   topology.Primary.DataVolumeID,
		EndpointEpoch: topology.Route.Generation,
	}
	runtimeID := ids.DeriveAt(ids.KindPlan, at, reviewID, "database-replacement-runtime")
	callbackDraft := draft
	callbackDraft.PriorRuntime = cloneInstanceRestoreReference(draft.PriorRuntime)
	callbackDraft.RestoreArtifact = cloneInstanceRestoreReference(draft.RestoreArtifact)
	review, err := service.managed(ctx, owner, callbackDraft, runtimeID, nil)
	if err != nil {
		if review != nil {
			clear(review.Preparation.RuntimeInput)
		}
		return zero, err
	}
	if review == nil {
		return zero, invalidDatabaseReplacementReview()
	}
	prepared, err := openReviewedManagedDatabaseReplacement(selected, draft, runtimeID, exclusions, artifact, *review)
	if err != nil {
		clear(review.Preparation.RuntimeInput)
		return zero, err
	}
	prepared.AffectedConsumers, prepared.ConsumerScopes, prepared.Claims = affected, scopes, claims
	return prepared, nil
}

func openReviewedManagedDatabaseReplacement(
	selected backupplanning.DatabaseReplacementSelection,
	draft change.Plan,
	runtimeID string,
	exclusions workexecution.Input,
	artifact *agentpb.BackupInstanceRestoreArtifact,
	review ManagedPostgresRestoreReview,
) (PreparedDatabaseReplacementReview, error) {
	var zero PreparedDatabaseReplacementReview
	prepared, owner := review.Preparation, selected.Backing
	catalog := selected.Postgres.Target
	compiled := prepared.Plan
	draft.CandidateInput = compiled.CandidateInput
	draftReference, err := draft.Reference()
	approval, approvalErr := compiled.Reference()
	if err != nil || approvalErr != nil || draftReference != approval ||
		review.Installation != catalog.Managed.InstallationReference ||
		compiled.CandidateInput.ID != runtimeID ||
		!slices.Contains(review.Conditions, keyvalue.Condition{
			Key: backingrecords.ManagedPostgresInstallationKey(
				owner.ProjectID,
			), ModRevision: catalog.Managed.InstallationRevision,
		}) ||
		!slices.Contains(review.Conditions, keyvalue.Condition{
			Key: backingpostgresruntime.Key(
				owner.EnvironmentID,
				owner.ServiceID,
			), ModRevision: catalog.Predecessor.ServingRevision,
		}) {
		return zero, invalidDatabaseReplacementReview()
	}
	if err := executionplan.ValidateBackupInstanceRestoreArtifactForPlan(compiled, artifact); err != nil {
		return zero, err
	}
	if _, err := executionplan.CaptureManagedPostgresPredecessor(compiled, prepared.Authority, catalog.Managed.Topology); err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(compiled, prepared.Authority, prepared.AuthorityInput,
		catalog.Predecessor.HostID, prepared.RuntimeInput)
	if err != nil {
		return zero, err
	}
	at, _ := ids.Timestamp(ids.KindPlan, draft.ID)
	if runtime.GetCompose().GetArtifactId() != ids.DeriveAt(ids.KindConfig, at, draft.ID, "instance-restore-compose") ||
		runtime.GetCompose().GetAuthorizedVolumeDir() != owner.Environment.VolumeDir {
		return zero, invalidDatabaseReplacementReview()
	}
	protected, err := managedInstanceRestoreApproval(approval, prepared.AuthorityInput)
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(slices.Clone(selected.Conditions), review.Conditions)
	if err != nil {
		return zero, err
	}
	return PreparedDatabaseReplacementReview{
		Selection:           selected,
		Artifact:            artifact,
		Origin:              selected.Origin,
		Impact:              selected.Impact,
		Plan:                compiled,
		Approval:            DatabaseReplacementApproval{Plan: protected, Exclusions: exclusions},
		Conditions:          guards,
		ManagedPreparation:  &prepared,
		ManagedPlanApproval: approval,
	}, nil
}

func managedDatabaseReplacementOwnerMatches(owner backingrecords.BackupOwner, plan change.Plan) bool {
	return owner.Adapter == "postgres" && owner.AdapterVersion == "16" && owner.ReadRevision > 0 &&
		plan.Mode == change.Managed &&
		plan.Operation == change.ReplaceWithDatabase &&
		!plan.Maintenance &&
		plan.PriorRuntime != nil &&
		owner.ProjectID == plan.BackingProject &&
		owner.EnvironmentID == plan.Environment &&
		owner.ServiceID == plan.Service
}
