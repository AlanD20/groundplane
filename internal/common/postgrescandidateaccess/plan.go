package postgrescandidateaccess

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	maximumCatalogDatabases   = 128
	maximumCatalogRoles       = 256
	maximumCatalogMemberships = 2048
)

// Scope names the exact private runtime admitted under a candidate grant.
// A Candidate implementation independently re-attests this runtime before
// every call, including its private socket, pinned image and storage identity.
type Scope struct {
	TaskID                     string
	AttemptID                  string
	HostID                     string
	PointID                    string
	VolumeID                   string
	ContainerID                string
	ContainerStartedAtUnixNano int64
	GrantRevision              int64
	Plan                       workexecution.Input
	Review                     workexecution.Input
}

// Catalog is a bounded, normalized view of the candidate. A backend must
// account for every login role, all role memberships, all application
// databases and a row for every reviewed role/database pair. The access
// profile includes effective PUBLIC/inherited privileges, ownership, schema,
// object and default ACLs. Anything outside a known exact profile is Unclassified.
type Catalog struct {
	Scope       Scope
	Roles       []Role
	Databases   []Database
	Memberships []Membership
	Access      []EffectiveAccess
}

type Role struct {
	Name  string
	Login bool
	// Elevated includes any role attributes or settings that exceed the
	// standard connection role, including superuser and bypass-RLS.
	Elevated bool
}

type Database struct {
	Name             string
	Owner            string
	AllowConnections bool
}

type Membership struct {
	Member string
	Role   string
}

type Profile uint8

const (
	Unclassified Profile = iota
	NoAccess
	OwnDatabase
	ManagedGrant
)

type EffectiveAccess struct {
	Role     string
	Database string
	Profile  Profile
}

type Grant struct {
	Role          string
	Database      string
	DatabaseOwner string
}

// Plan owns the authenticated scope and projection throughout execution.
type Plan struct {
	scope  Scope
	review Review
}

func Open(plan backingchange.Plan, attempt workexecution.Attempt, effect backingchange.Effect,
	scope Scope, review Review,
) (Plan, error) {
	if attempt.Validate() != nil || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		attempt.Executor.Executor != workexecution.Agent || attempt.Direction != workexecution.Forward ||
		!matchesRestoreAccessOperation(plan, review) || effect.Plan != attempt.Input || scope.Plan != attempt.Input ||
		scope.TaskID != attempt.TaskID || scope.AttemptID != attempt.ID || scope.HostID != attempt.Executor.HostID ||
		scope.GrantRevision <= 0 || scope.VolumeID != plan.CandidateVolume || scope.PointID != plan.RecoveryPoint ||
		scope.ContainerStartedAtUnixNano <= 0 || !validContainerID(scope.ContainerID) || review.Closure != plan.Consumers {
		return Plan{}, conflict("PostgreSQL candidate access scope differs from its approved restore effect")
	}
	first, err := (backingchange.Cutover{Plan: effect.Plan}).Begin(plan)
	if err != nil || first.Pending == nil || *first.Pending != effect {
		return Plan{}, conflict("PostgreSQL candidate access requires the initial private verification effect")
	}
	reference, err := CaptureReview(scope.Review.ID, review)
	if err != nil || reference != scope.Review {
		return Plan{}, invalidReview()
	}
	review.Consumers = slices.Clone(review.Consumers)
	review.Credentials = slices.Clone(review.Credentials)
	for index := range review.Credentials {
		review.Credentials[index].GrantAttachIDs = slices.Clone(review.Credentials[index].GrantAttachIDs)
	}
	return Plan{scope: scope, review: review}, nil
}

func matchesRestoreAccessOperation(plan backingchange.Plan, review Review) bool {
	switch plan.Operation {
	case backingchange.RestoreInstance:
		return review.SelectedDatabase == ""
	case backingchange.ReplaceWithDatabase:
		return review.SelectedDatabase != "" && review.SelectedDatabase == plan.Database
	default:
		return false
	}
}

type accessKey struct{ role, database string }

func (plan Plan) classify(catalog Catalog, final bool) ([]Grant, error) {
	if plan.scope.GrantRevision <= 0 || catalog.Scope != plan.scope || len(catalog.Roles) > maximumCatalogRoles ||
		len(catalog.Memberships) > maximumCatalogMemberships || len(catalog.Databases) > maximumCatalogDatabases ||
		len(catalog.Access) != len(plan.review.Credentials)*len(catalog.Databases) {
		return nil, conflict("PostgreSQL candidate access inventory is incomplete or belongs to another runtime")
	}
	byAttach := make(map[string]Credential, len(plan.review.Credentials))
	byRole := make(map[string]Credential, len(plan.review.Credentials))
	for _, credential := range plan.review.Credentials {
		byAttach[credential.Generation.AttachID], byRole[credential.Role] = credential, credential
	}
	if !matchesRoles(catalog, byRole, final) {
		return nil, conflict("PostgreSQL candidate has an unreviewed login, elevated role or role membership")
	}
	databases, err := selectDatabases(catalog, byRole)
	if err != nil {
		return nil, err
	}
	selected := plan.review.SelectedDatabase
	if selected != "" && (len(databases) != 1 || databases[selected].Name != selected) {
		return nil, conflict("PostgreSQL logical candidate contains a database outside the selected recovery point")
	}
	wanted := make(map[accessKey]Profile, len(byRole))
	for _, credential := range plan.review.Credentials {
		if credential.Database != "" && (selected == "" || credential.Database == selected) {
			own, exists := databases[credential.Database]
			if !exists || own.Owner != credential.Role || !own.AllowConnections {
				return nil, conflict("PostgreSQL candidate lacks an existing reviewed database and its original owner")
			}
			wanted[accessKey{credential.Role, credential.Database}] = OwnDatabase
		}
		for _, destination := range credential.GrantAttachIDs {
			wanted[accessKey{credential.Role, byAttach[destination].Database}] = ManagedGrant
		}
	}
	seen := make(map[accessKey]bool, len(catalog.Access))
	var missing []Grant
	for _, row := range catalog.Access {
		key := accessKey{row.Role, row.Database}
		database, exists := databases[row.Database]
		if seen[key] || !exists || byRole[row.Role].Role == "" {
			return nil, conflict("PostgreSQL candidate returned an inconsistent effective access inventory")
		}
		seen[key] = true
		expected := wanted[key]
		if expected == Unclassified {
			expected = NoAccess
		}
		if row.Profile == expected {
			continue
		}
		if !final && expected == ManagedGrant && row.Profile == NoAccess {
			missing = append(missing, Grant{Role: row.Role, Database: row.Database, DatabaseOwner: database.Owner})
			continue
		}
		return nil, conflict("PostgreSQL candidate has unreviewed or unverifiable effective database access")
	}
	slices.SortFunc(missing, func(left, right Grant) int {
		if order := strings.Compare(left.Role, right.Role); order != 0 {
			return order
		}
		return strings.Compare(left.Database, right.Database)
	})
	return missing, nil
}

func matchesRoles(catalog Catalog, reviewed map[string]Credential, final bool) bool {
	seen := make(map[string]bool, len(catalog.Roles))
	for _, role := range catalog.Roles {
		if !validCatalogName(role.Name) || seen[role.Name] {
			return false
		}
		seen[role.Name] = true
		if role.Name == "postgres" && (!role.Login || !role.Elevated) {
			return false
		}
		if reviewed[role.Name].Role == "" {
			if role.Name != "postgres" && role.Login {
				return false
			}
		} else if role.Elevated || final && !role.Login {
			return false
		}
	}
	for name := range reviewed {
		if !seen[name] {
			return false
		}
	}
	if !seen["postgres"] {
		return false
	}
	for _, membership := range catalog.Memberships {
		if !seen[membership.Member] || !seen[membership.Role] ||
			reviewed[membership.Member].Role != "" || reviewed[membership.Role].Role != "" {
			return false
		}
	}
	return true
}

func selectDatabases(catalog Catalog, roles map[string]Credential) (map[string]Database, error) {
	databases := make(map[string]Database, len(catalog.Databases))
	for _, database := range catalog.Databases {
		if !validCatalogName(database.Name) || !validCatalogName(database.Owner) ||
			databases[database.Name].Name != "" ||
			database.Name == "postgres" ||
			database.Name == "template0" ||
			database.Name == "template1" ||
			roles[database.Owner].Role != "" && roles[database.Owner].Database != database.Name {
			return nil, conflict("PostgreSQL candidate database ownership is outside the reviewed application scope")
		}
		databases[database.Name] = database
	}
	return databases, nil
}

func validCatalogName(name string) bool {
	return name != "" && len(name) <= 63 && utf8.ValidString(name) && !strings.ContainsRune(name, 0)
}

func validContainerID(value string) bool {
	var decoded [sha256.Size]byte
	if len(value) != hex.EncodedLen(len(decoded)) {
		return false
	}
	count, err := hex.Decode(decoded[:], []byte(value))
	return err == nil && count == len(decoded) && decoded != ([sha256.Size]byte{}) && value == strings.ToLower(value)
}

func conflict(message string) error { return errs.New(errs.KindStateConflict, message) }
