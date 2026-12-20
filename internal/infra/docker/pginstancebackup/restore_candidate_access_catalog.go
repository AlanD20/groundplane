package pginstancebackup

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// InspectRestoreCandidateAccess reads only the pinned peer socket of a running
// isolated restore candidate. The caller must own exclusive candidate work and
// supply the same acknowledged launch and storage as the reconciliation scope.
func (executor *Executor) InspectRestoreCandidateAccess(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch, recovered RestoreCandidateEvidence, scope postgrescandidateaccess.Scope,
	review postgrescandidateaccess.Review,
) (postgrescandidateaccess.Catalog, error) {
	var zero postgrescandidateaccess.Catalog
	if ctx == nil || validateRestoreLaunch(request, launch) != nil ||
		recovered.ContainerID != launch.ContainerID || recovered.ImageID != request.ImageID ||
		recovered.StartedAt.IsZero() || recovered.CatalogSHA256 != request.ExpectedCatalogSHA256 ||
		recovered.Storage.Stage != request.Stage || recovered.Storage.DockerVolume != launch.StageVolumeName ||
		recovered.Storage.DataInode == 0 || recovered.Storage.PayloadInode == 0 ||
		scope.TaskID != request.Stage.TaskID || scope.AttemptID != request.Stage.AttemptID ||
		scope.PointID != request.PointID || scope.ContainerID != launch.ContainerID ||
		scope.ContainerStartedAtUnixNano != recovered.StartedAt.UnixNano() || scope.GrantRevision <= 0 ||
		ids.Validate(
			ids.KindHost,
			scope.HostID,
		) != nil || ids.Validate(ids.KindVolume, scope.VolumeID) != nil || scope.Plan.Validate() != nil {
		return zero, invalidCandidateAccessCatalog()
	}
	sealed, err := postgrescandidateaccess.CaptureReview(scope.Review.ID, review)
	if err != nil || sealed != scope.Review {
		return zero, invalidCandidateAccessCatalog()
	}
	ctx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	if err := executor.requireAccessCatalogRuntime(ctx, request, launch, recovered); err != nil {
		return zero, err
	}
	collector := func(ctx context.Context, database, query string) ([]byte, error) {
		return executor.restoreCandidateAccessQuery(ctx, launch, database, query)
	}
	catalog, err := readCandidateAccessCatalog(ctx, scope, review, collector)
	if err != nil {
		return zero, err
	}
	if err := executor.requireAccessCatalogRuntime(ctx, request, launch, recovered); err != nil {
		return zero, err
	}
	return catalog, nil
}

func (executor *Executor) restoreCandidateAccessQuery(ctx context.Context, launch RestoreCandidateLaunch,
	database, query string,
) ([]byte, error) {
	if !validCandidateAccessDatabaseArgument(database) {
		return nil, invalidCandidateAccessCatalog()
	}
	return executor.docker(
		ctx,
		inspectionTime,
		"use private postgres candidate access",
		"container",
		"exec",
		"--user=70:70",
		"--env=PGOPTIONS=-c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path= -c search_path=pg_catalog",
		launch.ContainerID,
		"/usr/local/bin/psql",
		"--host="+restoreSocketDirectory,
		"--username=postgres",
		"--dbname="+database,
		"--no-password",
		"--no-psqlrc",
		"--quiet",
		"--tuples-only",
		"--no-align",
		"--set=ON_ERROR_STOP=1",
		"--command",
		query,
	)
}

func (executor *Executor) requireAccessCatalogRuntime(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch, recovered RestoreCandidateEvidence,
) error {
	observed, err := executor.observeRestoreCandidate(ctx, request, launch)
	if err != nil {
		return err
	}
	if !observed.State.Running || observed.State.Status != "running" ||
		!observed.State.StartedAt.Equal(recovered.StartedAt) {
		return invalidCandidateAccessCatalog()
	}
	storage, err := executor.restoreCandidateStorage(ctx, request, launch)
	if err != nil {
		return err
	}
	if storage != recovered.Storage {
		return invalidCandidateAccessCatalog()
	}
	return nil
}

type candidateClusterAccess struct {
	Start       string                               `json:"start"`
	Roles       []postgrescandidateaccess.Role       `json:"roles"`
	Databases   []postgrescandidateaccess.Database   `json:"databases"`
	Memberships []postgrescandidateaccess.Membership `json:"memberships"`
}

type candidateDatabaseAccess struct {
	Start    string                `json:"start"`
	Database string                `json:"database"`
	Owner    string                `json:"owner"`
	Rows     []candidateRoleAccess `json:"rows"`
}

type candidateRoleAccess struct {
	Role             string `json:"role"`
	Connect          *bool  `json:"connect"`
	Create           *bool  `json:"create"`
	Temporary        *bool  `json:"temporary"`
	NoLocalReference *bool  `json:"no_local_reference"`
	Supported        *bool  `json:"supported"`
	ManagedACL       *bool  `json:"managed_acl"`
}

func readCandidateAccessCatalog(
	ctx context.Context,
	scope postgrescandidateaccess.Scope,
	review postgrescandidateaccess.Review,
	read func(context.Context, string, string) ([]byte, error),
) (postgrescandidateaccess.Catalog, error) {
	var zero postgrescandidateaccess.Catalog
	cluster, err := readCandidateAccessRow[candidateClusterAccess](ctx, "postgres", candidateAccessClusterSQL, read)
	if err != nil {
		return zero, err
	}
	if !validPostmasterStart(cluster.Start) || !validCandidateCluster(cluster) {
		return zero, invalidCandidateAccessCatalog()
	}
	result := postgrescandidateaccess.Catalog{
		Scope:       scope,
		Roles:       cluster.Roles,
		Databases:   cluster.Databases,
		Memberships: cluster.Memberships,
	}
	if len(review.Credentials) == 0 {
		return result, nil
	}
	roleNames := make([]string, 0, len(review.Credentials))
	for _, credential := range review.Credentials {
		if !postgresidentity.ValidGenerated(credential.Role) {
			return zero, invalidCandidateAccessCatalog()
		}
		roleNames = append(roleNames, "'"+credential.Role+"'")
	}
	query := strings.Replace(candidateAccessDatabaseSQL, "__reviewed_roles__", strings.Join(roleNames, ","), 1)
	for _, database := range cluster.Databases {
		if !database.AllowConnections || !validCandidateAccessDatabaseArgument(database.Name) {
			return zero, invalidCandidateAccessCatalog()
		}
		observed, err := readCandidateAccessRow[candidateDatabaseAccess](ctx, database.Name, query, read)
		if err != nil {
			return zero, err
		}
		if observed.Start != cluster.Start || observed.Database != database.Name || observed.Owner != database.Owner ||
			len(observed.Rows) != len(review.Credentials) {
			return zero, invalidCandidateAccessCatalog()
		}
		seen := make(map[string]bool, len(observed.Rows))
		for _, row := range observed.Rows {
			if seen[row.Role] || !reviewIncludesCandidateRole(review, row.Role) || row.Connect == nil ||
				row.Create == nil ||
				row.Temporary == nil ||
				row.NoLocalReference == nil ||
				row.Supported == nil ||
				row.ManagedACL == nil {
				return zero, invalidCandidateAccessCatalog()
			}
			seen[row.Role] = true
			result.Access = append(result.Access, postgrescandidateaccess.EffectiveAccess{
				Role: row.Role, Database: database.Name, Profile: normalizeCandidateAccess(database, row)})
		}
	}
	return result, nil
}

func reviewIncludesCandidateRole(review postgrescandidateaccess.Review, role string) bool {
	for _, credential := range review.Credentials {
		if credential.Role == role {
			return true
		}
	}
	return false
}

func validCandidateCluster(catalog candidateClusterAccess) bool {
	if len(catalog.Roles) == 0 || len(catalog.Roles) > 256 || catalog.Databases == nil ||
		len(catalog.Databases) > 128 ||
		catalog.Memberships == nil ||
		len(catalog.Memberships) > 2048 {
		return false
	}
	roles := make(map[string]bool, len(catalog.Roles))
	for _, role := range catalog.Roles {
		if role.Name == "" || len(role.Name) > 63 || strings.ContainsRune(role.Name, 0) || roles[role.Name] {
			return false
		}
		roles[role.Name] = true
	}
	if !roles["postgres"] {
		return false
	}
	databases := make(map[string]bool, len(catalog.Databases))
	for _, database := range catalog.Databases {
		if !validCandidateAccessDatabaseArgument(database.Name) || database.Name == "postgres" ||
			database.Name == "template0" || database.Name == "template1" || !roles[database.Owner] || databases[database.Name] {
			return false
		}
		databases[database.Name] = true
	}
	for _, membership := range catalog.Memberships {
		if !roles[membership.Member] || !roles[membership.Role] {
			return false
		}
	}
	return true
}

func normalizeCandidateAccess(
	database postgrescandidateaccess.Database,
	row candidateRoleAccess,
) postgrescandidateaccess.Profile {
	switch {
	case !*row.Connect && !*row.Create && !*row.Temporary && *row.NoLocalReference && row.Role != database.Owner:
		return postgrescandidateaccess.NoAccess
	case !*row.Supported:
		return postgrescandidateaccess.Unclassified
	case row.Role == database.Owner && *row.Connect && *row.Create && *row.Temporary:
		return postgrescandidateaccess.OwnDatabase
	case row.Role != database.Owner && *row.Connect && !*row.Create && !*row.Temporary && *row.ManagedACL:
		return postgrescandidateaccess.ManagedGrant
	default:
		return postgrescandidateaccess.Unclassified
	}
}

func readCandidateAccessRow[T any](ctx context.Context, database, query string,
	read func(context.Context, string, string) ([]byte, error),
) (T, error) {
	var zero T
	output, err := read(ctx, database, query)
	defer clear(output)
	if err != nil {
		return zero, err
	}
	if len(output) == 0 || len(output) >= maximumOutput || !utf8.Valid(output) {
		return zero, invalidCandidateAccessCatalog()
	}
	decoder := json.NewDecoder(bytes.NewReader(output))
	decoder.DisallowUnknownFields()
	var observed T
	if decoder.Decode(&observed) != nil || decoder.Decode(new(any)) != io.EOF {
		return zero, invalidCandidateAccessCatalog()
	}
	return observed, nil
}

// libpq also accepts connection information in a database argument. The
// whitelist only accepts atoms and cannot select another endpoint or socket.
func validCandidateAccessDatabaseArgument(name string) bool {
	if len(name) == 0 || len(name) > 63 {
		return false
	}
	for _, character := range []byte(name) {
		if !(character >= 'A' && character <= 'Z' || character >= 'a' && character <= 'z' ||
			character >= '0' && character <= '9' || character == '.' || character == '-' || character == '_') {
			return false
		}
	}
	return true
}

func invalidCandidateAccessCatalog() error {
	return errs.New(errs.KindStateConflict, "private PostgreSQL candidate access catalog is incomplete or changed")
}
