package pginstancebackup

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
)

// initializeRetainedRoles adds only missing approved login identities. The
// subsequent common access plan classifies their full effective access before
// it can obtain or install any current credential.
func (candidate *logicalRestoreCandidateAccess) initializeRetainedRoles(ctx context.Context) error {
	if err := candidate.requireRuntime(ctx); err != nil {
		return err
	}
	cluster, err := readCandidateAccessRow[candidateClusterAccess](
		ctx,
		"postgres",
		candidateAccessClusterSQL,
		candidate.query,
	)
	if err != nil {
		return err
	}
	if !validPostmasterStart(cluster.Start) || !validCandidateCluster(cluster) ||
		!candidate.matchesSelectedDatabase(cluster.Databases) {
		return invalidCandidateAccessCatalog()
	}
	if err := candidate.requireRuntime(ctx); err != nil {
		return err
	}
	roles := make(map[string]postgrescandidateaccess.Role, len(cluster.Roles))
	for _, role := range cluster.Roles {
		approved := reviewIncludesCandidateRole(candidate.review, role.Name)
		if (role.Name == "postgres" && (!role.Login || !role.Elevated)) ||
			(role.Name != "postgres" && !approved && role.Login) || (approved && role.Elevated) {
			return invalidCandidateAccessCatalog()
		}
		roles[role.Name] = role
	}
	if !roles[candidate.owner].Login {
		return invalidCandidateAccessCatalog()
	}
	for _, membership := range cluster.Memberships {
		if reviewIncludesCandidateRole(candidate.review, membership.Role) ||
			reviewIncludesCandidateRole(candidate.review, membership.Member) {
			return invalidCandidateAccessCatalog()
		}
	}
	var missing []string
	for _, credential := range candidate.review.Credentials {
		if !postgresidentity.ValidGenerated(credential.Role) {
			return invalidCandidateAccessCatalog()
		}
		if _, present := roles[credential.Role]; !present {
			missing = append(missing, "'"+credential.Role+"'")
		}
	}
	if len(missing) == 0 {
		return nil
	}
	// Identifiers are already constrained to the generated ASCII grammar.
	query := strings.NewReplacer("__database__", candidate.database, "__owner__", candidate.owner,
		"__roles__", strings.Join(missing, ",")).Replace(logicalCandidateInitializeRolesSQL)
	output, err := candidate.query(ctx, "postgres", query)
	defer clear(output)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(output)) != "initialized" {
		return invalidCandidateAccessCatalog()
	}
	return candidate.requireRuntime(ctx)
}
