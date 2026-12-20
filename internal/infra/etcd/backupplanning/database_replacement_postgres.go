package backupplanning

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PostgresDatabaseReplacementCatalogRequest carries the fixed persisted
// authority between the trusted runtime selector and the host observer.
// The protected applied artifact is resolved at the host delivery boundary.
type PostgresDatabaseReplacementCatalogRequest struct {
	ReadRevision int64
	Authority    DatabaseReplacementInventoryAuthority
	Target       executionplan.PostgresRecoveryCatalogTarget
}

type PostgresDatabaseReplacementRuntimeSelector func(
	context.Context, int64, DatabaseReplacementInventoryAuthority,
) (executionplan.PostgresRecoveryCatalogTarget, error)

type PostgresDatabaseReplacementCatalogReader func(
	context.Context, PostgresDatabaseReplacementCatalogRequest,
) (executionplan.PostgresRecoveryCatalogObservation, error)

// PostgresDatabaseReplacementEvidence pins the catalog and its PostgreSQL,
// Docker, applied runtime and storage identities for review and recheck.
type PostgresDatabaseReplacementEvidence struct {
	Target        executionplan.PostgresRecoveryCatalogTarget
	Storage       change.PostgresStorageIdentity
	SQLPrimary    postgres16protocol.RecoveryCatalogPrimary
	CatalogSHA256 postgres16protocol.Digest
}

func NewPostgresDatabaseReplacementInventoryResolver(
	volumeRoot string,
	selectRuntime PostgresDatabaseReplacementRuntimeSelector,
	readCatalog PostgresDatabaseReplacementCatalogReader,
) (DatabaseReplacementInventoryResolver, error) {
	if selectRuntime == nil || readCatalog == nil {
		return nil, errs.New(
			errs.KindInternal,
			"PostgreSQL recovery catalog selection and observation are not configured",
		)
	}
	return func(ctx context.Context, input DatabaseReplacementInventoryRequest) (DatabaseReplacementInventory, error) {
		var zero DatabaseReplacementInventory
		if ctx == nil || !validPostgresReplacementAuthority(input) {
			return zero, databaseReplacementConflict(
				"PostgreSQL replacement requires a settled Backing runtime and running lifecycle intent",
			)
		}
		target, err := selectRuntime(ctx, input.ReadRevision, input.Authority)
		if err != nil {
			return zero, err
		}
		if !postgresReplacementTargetMatches(input.Authority, target) || target.Validate(volumeRoot) != nil {
			return zero, databaseReplacementConflict(
				"The observed PostgreSQL primary differs from the acknowledged Backing runtime",
			)
		}
		observation, err := readCatalog(ctx, PostgresDatabaseReplacementCatalogRequest{
			ReadRevision: input.ReadRevision, Authority: input.Authority, Target: target,
		})
		if err != nil {
			return zero, err
		}
		if err := observation.Validate(target); err != nil {
			return zero, err
		}
		digest, err := observation.Catalog.SHA256()
		if err != nil {
			return zero, err
		}
		databases, err := projectPostgresReplacementCatalog(observation.Catalog, input.Access)
		if err != nil {
			return zero, err
		}
		predecessor := target.Predecessor
		return DatabaseReplacementInventory{
			Authority: input.Authority,
			Primary: DatabaseReplacementPrimary{HostID: predecessor.HostID, ContainerID: predecessor.Target.ContainerID,
				StartedAt: predecessor.Target.StartedAt},
			Databases: databases,
			Postgres: &PostgresDatabaseReplacementEvidence{Target: target, Storage: observation.Storage,
				SQLPrimary: observation.Catalog.Primary, CatalogSHA256: digest},
		}, nil
	}, nil
}

func validPostgresReplacementAuthority(input DatabaseReplacementInventoryRequest) bool {
	owner := input.Authority
	return owner.Adapter == "postgres" && owner.AdapterVersion == "16" &&
		ids.Validate(
			ids.KindProject,
			owner.ProjectID,
		) == nil && ids.Validate(ids.KindEnvironment, owner.EnvironmentID) == nil &&
		ids.Validate(
			ids.KindService,
			owner.ServiceID,
		) == nil && owner.RuntimeRevision > 0 && owner.IntentRevision > 0 &&
		input.ReadRevision >= owner.RuntimeRevision && input.ReadRevision >= owner.IntentRevision &&
		input.ReadRevision >= owner.Managed.InstallationRevision &&
		recordcodec.ValidNonZeroSHA256(owner.RuntimeSHA256) && recordcodec.ValidNonZeroSHA256(owner.IntentSHA256) &&
		ids.Validate(
			ids.KindConfig,
			owner.AppliedArtifactID,
		) == nil && recordcodec.ValidNonZeroSHA256(owner.AppliedArtifactSHA256) &&
		workloadimage.LocalIDValid(owner.LocalImageID) && ids.Validate(ids.KindNetwork, owner.NetworkID) == nil
}

func postgresReplacementTargetMatches(
	authority DatabaseReplacementInventoryAuthority,
	target executionplan.PostgresRecoveryCatalogTarget,
) bool {
	predecessor := target.Predecessor
	physicalServiceID := authority.ServiceID
	if authority.Managed.InstallationRevision != 0 {
		if authority.Managed.Topology.ServiceID != authority.ServiceID ||
			authority.Managed.Topology.Primary != predecessor.Target {
			return false
		}
		physicalServiceID = authority.Managed.Topology.Primary.ServiceID
	}
	return predecessor.ServingRevision == authority.RuntimeRevision &&
		target.Managed == authority.Managed &&
		predecessor.Target.Engine == change.Postgres && predecessor.Target.ProjectID == authority.ProjectID &&
		predecessor.Target.EnvironmentID == authority.EnvironmentID && predecessor.Target.ServiceID == physicalServiceID &&
		predecessor.AppliedArtifactID == authority.AppliedArtifactID && predecessor.AppliedArtifactSHA256 == authority.AppliedArtifactSHA256 &&
		predecessor.Target.ImageID == authority.LocalImageID && predecessor.ConsumerNetworkID == authority.NetworkID
}

func (evidence *PostgresDatabaseReplacementEvidence) referenceDigest(authority DatabaseReplacementInventoryAuthority,
	primary DatabaseReplacementPrimary,
) (string, error) {
	if evidence == nil || !postgresReplacementTargetMatches(authority, evidence.Target) ||
		evidence.Target.PriorReference.Validate() != nil ||
		evidence.Target.Predecessor.HostID != primary.HostID ||
		evidence.Target.Predecessor.Target.ContainerID != primary.ContainerID ||
		!evidence.Target.Predecessor.Target.StartedAt.Equal(primary.StartedAt) ||
		!evidence.Storage.Valid() ||
		authority.Managed.InstallationRevision != 0 && evidence.Storage != authority.Managed.Topology.PrimaryStorage ||
		evidence.SQLPrimary.Validate() != nil ||
		evidence.SQLPrimary.PostmasterStartedAt.Before(primary.StartedAt.Add(-2*time.Second)) ||
		evidence.CatalogSHA256 == (postgres16protocol.Digest{}) {
		return "", invalidPostgresReplacementCatalog()
	}
	encoded, err := json.Marshal(evidence)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func projectPostgresReplacementCatalog(catalog postgres16protocol.RecoveryCatalog, access []DatabaseReplacementAccess) (
	[]change.CurrentRecoveryDatabase, error,
) {
	roles := make(map[string]postgres16protocol.RecoveryCatalogRole, len(catalog.Roles))
	for _, role := range catalog.Roles {
		roles[role.Name] = role
	}
	rows := make([]change.CurrentRecoveryDatabase, 0, len(catalog.Databases))
	databases := make(map[string]int, len(catalog.Databases))
	for index, database := range catalog.Databases {
		if database.Template && (database.Name == "template0" || database.Name == "template1") {
			continue
		}
		rows = append(rows, change.CurrentRecoveryDatabase{Name: database.Name})
		databases[database.Name] = index
	}
	parents := make(map[uint32][]uint32)
	for _, membership := range catalog.Memberships {
		if membership.Inherit {
			parents[membership.Member] = append(parents[membership.Member], membership.Role)
		}
	}
	attachIDs := make(map[string]bool, len(access))
	for _, binding := range access {
		role := roles[binding.Role]
		if ids.Validate(ids.KindAttach, binding.AttachID) != nil || attachIDs[binding.AttachID] ||
			!postgresidentity.ValidGenerated(binding.Role) || !role.Login || role.Superuser {
			return nil, invalidPostgresReplacementCatalog()
		}
		attachIDs[binding.AttachID] = true
		if binding.GrantOnly {
			if binding.Database != "" || len(binding.Grants) != 1 || role.Replication || role.CreateRole ||
				role.CreateDB ||
				role.BypassRLS ||
				slices.ContainsFunc(
					catalog.Memberships,
					func(membership postgres16protocol.RecoveryCatalogMembership) bool {
						return membership.Member == role.OID || membership.Role == role.OID
					},
				) {
				return nil, invalidPostgresReplacementCatalog()
			}
		} else {
			owned, ok := databases[binding.Database]
			if !postgresidentity.ValidGenerated(binding.Database) || !ok || catalog.Databases[owned].Owner != role.OID ||
				!directPostgresReplacementConnect(catalog.Databases[owned], role.OID) {
				return nil, invalidPostgresReplacementCatalog()
			}
		}
		for _, grant := range binding.Grants {
			target, ok := databases[grant]
			if !ok || !directPostgresReplacementConnect(catalog.Databases[target], role.OID) {
				return nil, invalidPostgresReplacementCatalog()
			}
		}
		privilegedRoles := postgresReplacementInheritedRoles(role.OID, parents)
		for i := range rows {
			database := catalog.Databases[databases[rows[i].Name]]
			if binding.GrantOnly && database.Owner == role.OID {
				return nil, invalidPostgresReplacementCatalog()
			}
			if database.AllowsLogin &&
				slices.ContainsFunc(database.ACL, func(grant postgres16protocol.RecoveryCatalogGrant) bool {
					return grant.Privilege == "CONNECT" && privilegedRoles[grant.Grantee]
				}) {
				if binding.GrantOnly && database.Name != binding.Grants[0] {
					return nil, invalidPostgresReplacementCatalog()
				}
				rows[i].ConsumerAttachIDs = append(rows[i].ConsumerAttachIDs, binding.AttachID)
			}
		}
	}
	for i := range rows {
		slices.Sort(rows[i].ConsumerAttachIDs)
	}
	return rows, nil
}

func directPostgresReplacementConnect(database postgres16protocol.RecoveryCatalogDatabase, role uint32) bool {
	return database.AllowsLogin &&
		slices.ContainsFunc(database.ACL, func(grant postgres16protocol.RecoveryCatalogGrant) bool {
			return grant.Privilege == "CONNECT" && grant.Grantee == role
		})
}

func postgresReplacementInheritedRoles(role uint32, parents map[uint32][]uint32) map[uint32]bool {
	held := map[uint32]bool{role: true}
	pending := []uint32{role}
	for len(pending) > 0 {
		member := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		for _, parent := range parents[member] {
			if !held[parent] {
				held[parent] = true
				pending = append(pending, parent)
			}
		}
	}
	return held
}

func invalidPostgresReplacementCatalog() error {
	return databaseReplacementConflict(
		"PostgreSQL recovery catalog cannot prove the reviewed runtime and exact database account access",
	)
}
