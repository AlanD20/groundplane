package composehelper

import (
	"encoding/hex"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const maximumMySQLCandidateAccessOwners = 12

// MySQLRestoreCredentialGeneration selects protected credential input without
// retaining a password or URL in the reviewed plan.
type MySQLRestoreCredentialGeneration struct {
	AttachID         string
	Revision         int64
	CiphertextSHA256 string
}

type MySQLRestoreCredential struct {
	Generation     MySQLRestoreCredentialGeneration
	Account        string
	Database       string
	GrantAttachIDs []string
}

// MySQLRestoreAccessReview is the exact current owner's credential cohort.
// A shared Attach is represented by its credential owner, not another account.
type MySQLRestoreAccessReview struct {
	Closure     workexecution.Input
	Credentials []MySQLRestoreCredential
}

type MySQLRestoreGrantMode uint8

const (
	MySQLRestoreEscapedDatabaseGrants MySQLRestoreGrantMode = iota + 1
	MySQLRestoreLiteralDatabaseGrants
)

// MySQLRestoreAccessIdentity must be observed through the Agent's authenticated
// private candidate channel, with the same container, process and storage on
// every readback. The plan itself does not open a Docker or database session.
type MySQLRestoreAccessIdentity struct {
	ContainerID string
	ServerUUID  string
	StartedAt   time.Time
	DataDevice  uint64
	DataInode   uint64
}

// MySQLRestoreAccessCatalog requires a complete read of every host variant of
// each reviewed account and the exact database privilege rows. The caller must
// independently verify the private candidate isolation and SQL log redaction.
type MySQLRestoreAccessCatalog struct {
	Identity              MySQLRestoreAccessIdentity
	Complete              bool
	CredentialSQLRedacted bool
	MandatoryRoles        bool
	GrantMode             MySQLRestoreGrantMode
	LowerCaseTableNames   int
	Databases             []string
	Accounts              []MySQLRestoreAccessAccount
}

type MySQLRestoreAccessAccount struct {
	User                  string
	Host                  string
	Locked                bool
	AuthenticationPlugin  string
	SecondaryPassword     bool
	GlobalOrSystemAccess  bool
	RoleOrProxy           bool
	Restricted            bool
	OtherObjectPrivileges bool
	DatabaseGrants        []MySQLRestoreDatabaseGrant
}

// MySQLRestoreDatabaseGrant is an observed database-level privilege row in
// actual server syntax, including any wildcard escaping in its database key.
type MySQLRestoreDatabaseGrant struct {
	DatabaseKey string
	All         bool
	GrantOption bool
}

type mySQLRestoreAccessOwner struct {
	credential MySQLRestoreCredential
	databases  []string
	before     MySQLRestoreAccessAccount
	exists     bool
}

type MySQLRestoreAccessPlan struct {
	identity MySQLRestoreAccessIdentity
	mode     MySQLRestoreGrantMode
	owners   []mySQLRestoreAccessOwner
}

// PrepareMySQLRestoreAccessPlan validates that the reviewed credentials name
// only exact generated application accounts. It neither creates databases nor
// removes foreign accounts. A missing reviewed database requires a new review.
func PrepareMySQLRestoreAccessPlan(
	review MySQLRestoreAccessReview,
	catalog MySQLRestoreAccessCatalog,
) (MySQLRestoreAccessPlan, error) {
	var zero MySQLRestoreAccessPlan
	if review.Closure.Validate() != nil || len(review.Credentials) == 0 ||
		len(review.Credentials) > maximumMySQLCandidateAccessOwners ||
		!validMySQLRestoreAccessCatalog(catalog) {
		return zero, invalidMySQLRestoreAccess()
	}
	owners := make(map[string]int, len(review.Credentials))
	accounts := make(map[string]int, len(review.Credentials))
	plan := MySQLRestoreAccessPlan{
		identity: catalog.Identity,
		mode:     catalog.GrantMode,
		owners:   make([]mySQLRestoreAccessOwner, len(review.Credentials)),
	}
	previous := ""
	for index, credential := range review.Credentials {
		id := credential.Generation.AttachID
		if id <= previous || !validMySQLRestoreCredential(credential) ||
			!slices.Contains(catalog.Databases, credential.Database) {
			return zero, invalidMySQLRestoreAccess()
		}
		if _, collision := accounts[credential.Account]; collision {
			return zero, invalidMySQLRestoreAccess()
		}
		previous = id
		owners[id], accounts[credential.Account] = index, index
		plan.owners[index] = mySQLRestoreAccessOwner{credential: credential, databases: []string{credential.Database}}
	}
	for index := range plan.owners {
		owner := &plan.owners[index]
		previous := ""
		for _, destination := range owner.credential.GrantAttachIDs {
			target, exists := owners[destination]
			if !exists || destination <= previous || target == index {
				return zero, invalidMySQLRestoreAccess()
			}
			previous = destination
			owner.databases = append(owner.databases, plan.owners[target].credential.Database)
		}
		owner.credential.GrantAttachIDs = nil
		slices.Sort(owner.databases)
	}
	for _, account := range catalog.Accounts {
		index, reviewed := accounts[account.User]
		if !reviewed {
			continue
		}
		owner := &plan.owners[index]
		if owner.exists || !modifiableMySQLRestoreAccount(account) {
			return zero, invalidMySQLRestoreAccess()
		}
		owner.exists, owner.before = true, account
		owner.before.DatabaseGrants = nil
	}
	return plan, nil
}

func validMySQLRestoreAccessCatalog(catalog MySQLRestoreAccessCatalog) bool {
	return catalog.Complete && catalog.CredentialSQLRedacted && !catalog.MandatoryRoles &&
		catalog.LowerCaseTableNames == 0 &&
		(catalog.GrantMode == MySQLRestoreEscapedDatabaseGrants || catalog.GrantMode == MySQLRestoreLiteralDatabaseGrants) &&
		validMySQLRestoreAccessIdentity(catalog.Identity)
}

func validMySQLRestoreAccessIdentity(identity MySQLRestoreAccessIdentity) bool {
	return validMySQLRestoreDigest(identity.ContainerID) && mysql84protocol.ValidInstanceUUID(identity.ServerUUID) &&
		!identity.StartedAt.IsZero() && identity.DataDevice > 0 && identity.DataInode > 0
}

func validMySQLRestoreCredential(value MySQLRestoreCredential) bool {
	generation := value.Generation
	if ids.Validate(ids.KindAttach, generation.AttachID) != nil || generation.Revision <= 0 ||
		!validMySQLRestoreDigest(generation.CiphertextSHA256) ||
		len(value.Account) < 8 ||
		len(value.Account) > 32 ||
		value.Account != value.Database ||
		len(value.GrantAttachIDs) >= maximumMySQLCandidateAccessOwners {
		return false
	}
	body := strings.TrimPrefix(generation.AttachID, string(ids.KindAttach)+"_")
	label, found := strings.CutSuffix(value.Account, "_"+strings.ToLower(body[10:16]))
	if !found || label == "" {
		return false
	}
	for _, character := range []byte(label) {
		if !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' ||
			character == '_' || character == '.' || character == '-') {
			return false
		}
	}
	return true
}

func validMySQLRestoreDigest(value string) bool {
	var digest [32]byte
	n, err := hex.Decode(digest[:], []byte(value))
	return err == nil && n == len(digest) && len(value) == 2*len(digest) && digest != ([32]byte{}) &&
		value == strings.ToLower(value)
}

func modifiableMySQLRestoreAccount(account MySQLRestoreAccessAccount) bool {
	return account.Host == "%" && !account.GlobalOrSystemAccess && !account.RoleOrProxy && !account.Restricted
}

func invalidMySQLRestoreAccess() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL candidate access differs from its reviewed credential scope or complete private catalog",
	)
}
