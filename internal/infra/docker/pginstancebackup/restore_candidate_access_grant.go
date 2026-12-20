package pginstancebackup

import (
	"bytes"
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ApplyRestoreCandidateAccessGrant admits an exact, previously reviewed
// PostgreSQL grant against the isolated candidate. It can be used as the Grant
// side of Plan.Reconcile once a separately authorized credential provider is
// available. It cannot change a password, role, database owner or endpoint.
func (executor *Executor) ApplyRestoreCandidateAccessGrant(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch, recovered RestoreCandidateEvidence, scope postgrescandidateaccess.Scope,
	review postgrescandidateaccess.Review, plan postgrescandidateaccess.Plan, grant postgrescandidateaccess.Grant,
) error {
	if ctx == nil || !postgresidentity.ValidGenerated(grant.Role) || !postgresidentity.ValidGenerated(grant.Database) ||
		grant.DatabaseOwner != grant.Database || grant.Role == grant.DatabaseOwner {
		return invalidPrivateCandidateGrant()
	}
	ctx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	before, err := executor.InspectRestoreCandidateAccess(ctx, request, launch, recovered, scope, review)
	if err != nil {
		return err
	}
	missing, err := plan.AuthorizeGrant(before, grant)
	if err != nil || !missing {
		return err
	}
	// Substitution is limited to generated identifiers, which are ASCII atoms
	// and cannot close a SQL literal, alter connection options, or add SQL.
	query := strings.NewReplacer("__database__", grant.Database, "__role__", grant.Role).
		Replace(candidateAccessGrantSQL)
	output, err := executor.restoreCandidateAccessQuery(ctx, launch, grant.Database, query)
	defer clear(output)
	if err != nil {
		return err
	}
	if !bytes.Equal(bytes.TrimSpace(output), []byte("granted")) {
		return invalidPrivateCandidateGrant()
	}
	after, err := executor.InspectRestoreCandidateAccess(ctx, request, launch, recovered, scope, review)
	if err != nil {
		return err
	}
	return plan.VerifyGrantTransition(before, after, grant)
}

func invalidPrivateCandidateGrant() error {
	return errs.New(errs.KindStateConflict, "private PostgreSQL candidate could not confirm the exact reviewed grant")
}
