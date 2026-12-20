package postgres16protocol

import (
	"cmp"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	MaximumRecoveryCatalogRows  = 4096
	MaximumRecoveryCatalogBytes = 4 << 20
)

// RecoveryCatalog is one primary's repeatable-read inventory of SQL
// databases, roles and membership. Database and role names need not be
// Groundplane-generated. The catalog contains no role credentials.
type RecoveryCatalog struct {
	Primary     RecoveryCatalogPrimary      `json:"primary"`
	Databases   []RecoveryCatalogDatabase   `json:"databases"`
	Roles       []RecoveryCatalogRole       `json:"roles"`
	Memberships []RecoveryCatalogMembership `json:"memberships"`
}

type RecoveryCatalogPrimary struct {
	ServerVersion       string    `json:"version"`
	SystemID            string    `json:"system_id"`
	PostmasterStartedAt time.Time `json:"started_at"`
}

type RecoveryCatalogDatabase struct {
	OID         uint32                 `json:"oid"`
	Name        string                 `json:"name"`
	Owner       uint32                 `json:"owner"`
	Template    bool                   `json:"template"`
	AllowsLogin bool                   `json:"allows_login"`
	DefaultACL  bool                   `json:"default_acl"`
	ACL         []RecoveryCatalogGrant `json:"acl"`
}

type RecoveryCatalogGrant struct {
	Grantee   uint32 `json:"grantee"`
	Grantor   uint32 `json:"grantor"`
	Privilege string `json:"privilege"`
	Grantable bool   `json:"grantable"`
}

type RecoveryCatalogRole struct {
	OID         uint32 `json:"oid"`
	Name        string `json:"name"`
	Login       bool   `json:"login"`
	Superuser   bool   `json:"superuser"`
	Inherits    bool   `json:"inherits"`
	Replication bool   `json:"replication"`
	CreateRole  bool   `json:"create_role"`
	CreateDB    bool   `json:"create_db"`
	BypassRLS   bool   `json:"bypass_rls"`
}

type RecoveryCatalogMembership struct {
	OID     uint32 `json:"oid"`
	Role    uint32 `json:"role"`
	Member  uint32 `json:"member"`
	Grantor uint32 `json:"grantor"`
	Admin   bool   `json:"admin"`
	Inherit bool   `json:"inherit"`
	Set     bool   `json:"set"`
}

func (primary RecoveryCatalogPrimary) Validate() error {
	systemID, err := strconv.ParseUint(primary.SystemID, 10, 64)
	if err != nil || systemID == 0 || strconv.FormatUint(systemID, 10) != primary.SystemID ||
		validateVersionNumber(primary.ServerVersion) != nil || primary.PostmasterStartedAt.IsZero() ||
		primary.PostmasterStartedAt.Location() != time.UTC {
		return invalid("PostgreSQL recovery catalog has no exact primary identity")
	}
	return nil
}

func (catalog RecoveryCatalog) Validate() error {
	if catalog.Primary.Validate() != nil || len(catalog.Databases) == 0 || len(catalog.Roles) == 0 ||
		catalog.Memberships == nil || len(catalog.Databases) > MaximumRecoveryCatalogRows ||
		len(catalog.Roles) > MaximumRecoveryCatalogRows || len(catalog.Memberships) > MaximumRecoveryCatalogRows {
		return invalid("PostgreSQL recovery catalog is incomplete or exceeds its bound")
	}
	roles := make(map[uint32]bool, len(catalog.Roles))
	names := make(map[string]bool, len(catalog.Roles))
	last := uint32(0)
	for _, role := range catalog.Roles {
		if role.OID <= last || !validRecoveryCatalogName(role.Name) || names[role.Name] {
			return invalid("PostgreSQL recovery catalog role identities are ambiguous")
		}
		last, roles[role.OID], names[role.Name] = role.OID, true, true
	}
	clear(names)
	last = 0
	for _, database := range catalog.Databases {
		if database.OID <= last || !validRecoveryCatalogName(database.Name) || names[database.Name] ||
			!roles[database.Owner] || database.ACL == nil ||
			!slices.IsSortedFunc(database.ACL, compareRecoveryCatalogGrant) {
			return invalid("PostgreSQL recovery catalog database identities are ambiguous")
		}
		for i, grant := range database.ACL {
			if (grant.Grantee != 0 && !roles[grant.Grantee]) || !roles[grant.Grantor] ||
				!validRecoveryCatalogPrivilege(grant.Privilege) || (grant.Grantee == 0 && grant.Grantable) ||
				(i > 0 && compareRecoveryCatalogGrant(database.ACL[i-1], grant) == 0) {
				return invalid("PostgreSQL recovery catalog database privilege is ambiguous")
			}
		}
		last, names[database.Name] = database.OID, true
	}
	last = 0
	for _, membership := range catalog.Memberships {
		if membership.OID <= last || !roles[membership.Role] || !roles[membership.Member] ||
			!roles[membership.Grantor] {
			return invalid("PostgreSQL recovery catalog membership identities are ambiguous")
		}
		last = membership.OID
	}
	return nil
}

func compareRecoveryCatalogGrant(a, b RecoveryCatalogGrant) int {
	return cmp.Or(
		cmp.Compare(a.Grantee, b.Grantee),
		cmp.Compare(a.Grantor, b.Grantor),
		strings.Compare(a.Privilege, b.Privilege),
	)
}

func validRecoveryCatalogPrivilege(privilege string) bool {
	return privilege == "CONNECT" || privilege == "CREATE" || privilege == "TEMPORARY"
}

// SHA256 binds the catalog rows independently of the connection time and
// server epoch. Use the full observation when comparing runtime incarnation.
func (catalog RecoveryCatalog) SHA256() (Digest, error) {
	if err := catalog.Validate(); err != nil {
		return Digest{}, err
	}
	rows := struct {
		Databases   []RecoveryCatalogDatabase   `json:"databases"`
		Roles       []RecoveryCatalogRole       `json:"roles"`
		Memberships []RecoveryCatalogMembership `json:"memberships"`
	}{catalog.Databases, catalog.Roles, catalog.Memberships}
	encoded, err := json.Marshal(rows)
	if err != nil || len(encoded) > MaximumRecoveryCatalogBytes {
		return Digest{}, invalid("PostgreSQL recovery catalog encoding exceeds its bound")
	}
	return domainSeparatedDigest("groundplane.postgres16.recovery-catalog.v1", encoded), nil
}

func validRecoveryCatalogName(value string) bool {
	return value != "" && len(value) <= 63 && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}
