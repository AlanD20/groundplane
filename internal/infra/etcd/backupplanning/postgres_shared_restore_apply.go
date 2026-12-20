package backupplanning

import (
	"context"
	"slices"
	"strings"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresSharedDatabaseRestoreApplySelection struct {
	Review         PostgresSharedDatabaseRestoreSelection
	ConsumerScopes []workexecution.Scope
	Claims         []workexecution.Claim
}

// ConfirmPostgresSharedDatabaseRestoreApply reopens the logical Point and
// recomputes the protected catalog and complete access closure at a fresh
// committed view. Publication must apply Review.Conditions while acquiring
// the backing and consumer environment exclusions and the exact Claims.
// The executor must still establish its final committed-write boundary.
func (planner *Planner) ConfirmPostgresSharedDatabaseRestoreApply(
	ctx context.Context,
	input DatabaseReplacementSelectionInput,
	plan change.Plan,
	approval workexecution.Input,
) (PostgresSharedDatabaseRestoreApplySelection, error) {
	var zero PostgresSharedDatabaseRestoreApplySelection
	reference, err := plan.Reference()
	if err != nil {
		return zero, err
	}
	if reference != approval || input.FixedRevision != 0 || plan.Operation != change.RestoreDatabase ||
		plan.BackingProject != input.BackingProjectID || plan.RecoveryPoint != input.RecoveryPointID {
		return zero, invalidPostgresSharedRestoreApproval()
	}
	selection, err := planner.PreparePostgresSharedDatabaseRestoreSelection(ctx, input)
	if err != nil {
		return zero, err
	}
	return matchPostgresSharedDatabaseRestoreApply(selection, plan)
}

func matchPostgresSharedDatabaseRestoreApply(selection PostgresSharedDatabaseRestoreSelection, plan change.Plan) (
	PostgresSharedDatabaseRestoreApplySelection, error,
) {
	var zero PostgresSharedDatabaseRestoreApplySelection
	material, err := selection.Reference(plan.Consumers.ID)
	if err != nil {
		return zero, err
	}
	backing, predecessor := selection.Backing, selection.Postgres.Target
	if plan.Validate() != nil || plan.Operation != change.RestoreDatabase || plan.Consumers != material ||
		plan.BackingProject != backing.ProjectID || plan.Environment != backing.EnvironmentID || plan.Service != backing.ServiceID ||
		plan.RecoveryPoint != selection.Point.Record.ID || plan.Database != selection.Database.Database ||
		plan.PriorRuntime == nil || *plan.PriorRuntime != predecessor.PriorReference || plan.PriorVolume != predecessor.Predecessor.Target.DataVolumeID ||
		plan.CandidateInput.ID == material.ID || plan.PriorRuntime.ID == material.ID || plan.CandidateInput.ID == plan.PriorRuntime.ID {
		return zero, invalidPostgresSharedRestoreApproval()
	}
	scopes, claims, err := postgresSharedDatabaseRestoreClaims(selection)
	if err != nil {
		return zero, err
	}
	return PostgresSharedDatabaseRestoreApplySelection{Review: selection, ConsumerScopes: scopes, Claims: claims}, nil
}

func postgresSharedDatabaseRestoreClaims(selection PostgresSharedDatabaseRestoreSelection) (
	[]workexecution.Scope, []workexecution.Claim, error,
) {
	if err := selection.Origin.Validate(); err != nil || selection.Origin.TenantID == "" ||
		selection.Origin.EnvironmentID == "" {
		return nil, nil, invalidPostgresSharedRestoreApproval()
	}
	known := make(map[string]workexecution.Scope, len(selection.Consumers))
	for _, consumer := range selection.Consumers {
		scope := workexecution.Scope{
			TenantID:      consumer.TenantID,
			ProjectID:     consumer.ProjectID,
			EnvironmentID: consumer.EnvironmentID,
		}
		if scope.Validate() != nil || scope.TenantID == "" || scope.EnvironmentID == "" ||
			scope.EnvironmentID == selection.Backing.EnvironmentID {
			return nil, nil, invalidPostgresSharedRestoreApproval()
		}
		if previous, found := known[scope.EnvironmentID]; found && previous != scope {
			return nil, nil, invalidPostgresSharedRestoreApproval()
		}
		known[scope.EnvironmentID] = scope
	}
	if known[selection.Origin.EnvironmentID] != selection.Origin {
		return nil, nil, invalidPostgresSharedRestoreApproval()
	}
	if len(known)+2 > workexecution.MaximumClaims {
		return nil, nil, errs.New(
			errs.KindValidationFailed,
			"PostgreSQL database restore exceeds its bounded native claims",
		)
	}
	scopes := make([]workexecution.Scope, 0, len(known))
	for _, scope := range known {
		scopes = append(scopes, scope)
	}
	slices.SortFunc(
		scopes,
		func(a, b workexecution.Scope) int { return strings.Compare(a.EnvironmentID, b.EnvironmentID) },
	)
	environments := make([]string, 0, len(scopes)+1)
	environments = append(environments, selection.Backing.EnvironmentID)
	for _, scope := range scopes {
		environments = append(environments, scope.EnvironmentID)
	}
	slices.Sort(environments)
	claims := make([]workexecution.Claim, 0, len(environments)+1)
	for _, environment := range environments {
		claims = append(claims, workexecution.Claim{ScopeID: environment})
	}
	claims = append(claims, workexecution.Claim{ScopeID: selection.Backing.ServiceID})
	return scopes, claims, nil
}

func invalidPostgresSharedRestoreApproval() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL database restore differs from the exact approved Point, runtime or consumer scope",
	)
}
