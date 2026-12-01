package githubconnection

import (
	"crypto/sha256"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	RegistrationIDKind          ids.Kind = "ghr"
	MaximumRegistrationLifetime          = 30 * time.Minute
	RegistrationExchangeWindow           = 30 * time.Second
)

type RegistrationPhase string

const (
	RegistrationAwaitingGitHub       RegistrationPhase = "awaiting_github"
	RegistrationExchanging           RegistrationPhase = "exchanging"
	RegistrationAwaitingInstallation RegistrationPhase = "awaiting_installation"
	RegistrationConnected            RegistrationPhase = "connected"
	RegistrationCancelled            RegistrationPhase = "cancelled"
	RegistrationExpired              RegistrationPhase = "expired"
	RegistrationExchangeUnknown      RegistrationPhase = "exchange_unknown"
)

type RegistrationIdentity struct {
	ID    string `json:"id"`
	Scope Scope  `json:"scope"`
}

type GitHubAccountKind string

const (
	GitHubUser         GitHubAccountKind = "User"
	GitHubOrganization GitHubAccountKind = "Organization"
)

// RegistrationAccount is the requested GitHub ownership before conversion.
// The personal registration form delegates selection of the User to GitHub.
type RegistrationAccount struct {
	Kind         GitHubAccountKind `json:"kind"`
	Organization string            `json:"organization,omitempty"`
}

type RegistrationGitHubAccount struct {
	ID    int64             `json:"id"`
	Kind  GitHubAccountKind `json:"kind"`
	Login string            `json:"login"`
}

type RegisteredApp struct {
	ID    int64                     `json:"id"`
	Slug  string                    `json:"slug"`
	Owner RegistrationGitHubAccount `json:"owner"`
}

type RegistrationProof struct {
	State   [sha256.Size]byte `json:"state_hash"`
	Browser [sha256.Size]byte `json:"browser_hash"`
}

type RegistrationLaunchProof struct {
	Digest     [sha256.Size]byte `json:"digest"`
	Ciphertext []byte            `json:"ciphertext"`
}

type RegistrationExchange struct {
	AttemptID string    `json:"attempt_id"`
	Until     time.Time `json:"until"`
}

// RegistrationCredentialBinding must be authenticated inside the encrypted
// envelope and checked when opening it. The outer binding is also checked on
// installation and staging to reject protected material for a different owner.
type RegistrationCredentialBinding struct {
	Registration RegistrationIdentity `json:"registration"`
	AttemptID    string               `json:"attempt_id"`
	App          RegisteredApp        `json:"app"`
}

type ProtectedRegistrationCredentials struct {
	Binding    RegistrationCredentialBinding `json:"binding"`
	Ciphertext []byte                        `json:"ciphertext"`
}

type RegistrationConnectIntent struct {
	InstallationID int64             `json:"installation_id"`
	RequestDigest  [sha256.Size]byte `json:"request_digest"`
}

type RegistrationReceipt struct {
	Intent       RegistrationConnectIntent `json:"intent"`
	ConnectionID string                    `json:"connection_id"`
}

// Registration stores an immutable owner, a single exchange grant, and at
// most one protected credential payload. No phase stores the raw form,
// callback code, state, browser cookie, App token or plaintext credentials.
type Registration struct {
	Identity       RegistrationIdentity              `json:"identity"`
	Name           string                            `json:"name"`
	Account        RegistrationAccount               `json:"account"`
	Previews       bool                              `json:"previews"`
	ManifestDigest [sha256.Size]byte                 `json:"manifest_digest"`
	Phase          RegistrationPhase                 `json:"phase"`
	CreatedAt      time.Time                         `json:"created_at"`
	UpdatedAt      time.Time                         `json:"updated_at"`
	ExpiresAt      time.Time                         `json:"expires_at"`
	Proof          *RegistrationProof                `json:"proof,omitempty"`
	Launch         *RegistrationLaunchProof          `json:"launch,omitempty"`
	Exchange       *RegistrationExchange             `json:"exchange,omitempty"`
	Credentials    *ProtectedRegistrationCredentials `json:"credentials,omitempty"`
	Receipt        *RegistrationReceipt              `json:"receipt,omitempty"`
}

type RegistrationBegin struct {
	Identity       RegistrationIdentity
	Name           string
	Account        RegistrationAccount
	Previews       bool
	ManifestDigest [sha256.Size]byte
	Proof          RegistrationProof
	Launch         *RegistrationLaunchProof
	At             time.Time
	ExpiresAt      time.Time
}

func BeginRegistration(input RegistrationBegin) (Registration, error) {
	proof := input.Proof
	record := Registration{
		Identity: input.Identity, Name: input.Name, Account: input.Account, Previews: input.Previews,
		ManifestDigest: input.ManifestDigest,
		Phase:          RegistrationAwaitingGitHub, CreatedAt: input.At, UpdatedAt: input.At, ExpiresAt: input.ExpiresAt,
		Proof: &proof,
	}
	if input.Launch != nil {
		record.Proof = nil
		record.Launch = &RegistrationLaunchProof{
			Digest:     input.Launch.Digest,
			Ciphertext: slices.Clone(input.Launch.Ciphertext),
		}
	}
	if err := record.Validate(); err != nil {
		clearRegistrationCiphertext(record)
		return Registration{}, err
	}
	return record, nil
}

// Validate bounds every persisted phase before storage serves reads or writes.
func (record Registration) Validate() error {
	if ids.Validate(RegistrationIDKind, record.Identity.ID) != nil || record.Identity.Scope.validate() != nil ||
		!validRegistrationName(record.Name) || !record.Account.valid() || !nonzeroDigest(record.ManifestDigest) ||
		!recordcodec.IsCanonicalUTC(record.CreatedAt) || !recordcodec.IsCanonicalUTC(record.UpdatedAt) ||
		!recordcodec.IsCanonicalUTC(record.ExpiresAt) || record.UpdatedAt.Before(record.CreatedAt) ||
		!record.CreatedAt.Before(
			record.ExpiresAt,
		) || record.ExpiresAt.Sub(record.CreatedAt) > MaximumRegistrationLifetime ||
		!record.validPhase() {
		return errs.New(errs.KindValidationFailed, "GitHub App registration record is invalid")
	}
	return nil
}

func (record Registration) validPhase() bool {
	if !record.UpdatedAt.Before(record.ExpiresAt) && record.Phase != RegistrationExpired &&
		record.Phase != RegistrationExchangeUnknown {
		return false
	}
	if record.Launch != nil {
		return record.Phase == RegistrationAwaitingGitHub && record.Proof == nil && record.Exchange == nil &&
			record.Credentials == nil && record.Receipt == nil && record.UpdatedAt.Equal(record.CreatedAt) &&
			nonzeroDigest(
				record.Launch.Digest,
			) && len(record.Launch.Ciphertext) > 0 && len(record.Launch.Ciphertext) <= 4096
	}
	switch record.Phase {
	case RegistrationAwaitingGitHub:
		return record.Proof != nil && record.Proof.valid() && record.Exchange == nil &&
			record.Credentials == nil && record.Receipt == nil
	case RegistrationExchanging:
		return record.Proof != nil && record.Proof.valid() && record.Exchange != nil &&
			record.Credentials == nil && record.Receipt == nil &&
			ids.Validate(ids.KindOperation, record.Exchange.AttemptID) == nil &&
			record.Exchange.Until.Equal(exchangeDeadline(record.UpdatedAt, record.ExpiresAt)) &&
			recordcodec.IsCanonicalUTC(record.Exchange.Until)
	case RegistrationAwaitingInstallation:
		return record.Proof != nil && record.Proof.valid() && record.Exchange == nil &&
			record.Receipt == nil && record.Credentials != nil &&
			record.validCredentials(*record.Credentials)
	case RegistrationConnected:
		return record.Proof == nil && record.Exchange == nil && record.Credentials == nil && record.Receipt != nil &&
			record.Receipt.Intent.valid() && ids.Validate(IDKind, record.Receipt.ConnectionID) == nil
	case RegistrationExchangeUnknown:
		validProof := record.Proof != nil && record.Proof.valid()
		if !record.UpdatedAt.Before(record.ExpiresAt) {
			validProof = record.Proof == nil
		}
		return validProof && record.Exchange == nil && record.Credentials == nil && record.Receipt == nil
	case RegistrationExpired, RegistrationCancelled:
		return record.Proof == nil && record.Exchange == nil && record.Credentials == nil && record.Receipt == nil &&
			(record.Phase != RegistrationExpired || !record.UpdatedAt.Before(record.ExpiresAt))
	default:
		return false
	}
}

func (record Registration) validCredentials(credentials ProtectedRegistrationCredentials) bool {
	return credentials.Binding.Registration == record.Identity &&
		ids.Validate(ids.KindOperation, credentials.Binding.AttemptID) == nil &&
		record.Account.matches(credentials.Binding.App) &&
		len(credentials.Ciphertext) > 0 && len(credentials.Ciphertext) <= maxCiphertext
}

func (account RegistrationAccount) valid() bool {
	return account.Kind == GitHubUser && account.Organization == "" ||
		account.Kind == GitHubOrganization && validRegistrationLogin(account.Organization)
}

func (account RegistrationAccount) matches(app RegisteredApp) bool {
	return app.ID > 0 && validRegistrationSlug(app.Slug) && app.Owner.valid() && app.Owner.Kind == account.Kind &&
		(account.Kind == GitHubUser || strings.EqualFold(app.Owner.Login, account.Organization))
}

func (account RegistrationGitHubAccount) valid() bool {
	return account.ID > 0 && (account.Kind == GitHubUser || account.Kind == GitHubOrganization) &&
		validRegistrationLogin(account.Login)
}

func (account RegistrationGitHubAccount) matches(other RegistrationGitHubAccount) bool {
	return account.ID == other.ID && account.Kind == other.Kind && strings.EqualFold(account.Login, other.Login)
}

func validRegistrationSlug(value string) bool {
	return len(value) > 0 && len(value) <= 100 && value[0] != '-' &&
		strings.IndexFunc(value, func(character rune) bool {
			return character != '-' && (character < 'a' || character > 'z') && (character < '0' || character > '9')
		}) == -1
}

func validRegistrationLogin(value string) bool {
	return len(value) <= 39 && !strings.HasSuffix(value, "-") && !strings.Contains(value, "--") &&
		validRegistrationSlug(strings.ToLower(value))
}

func validRegistrationName(value string) bool {
	return len(value) > 0 && len(value) <= 128 && utf8.ValidString(value) &&
		strings.TrimSpace(value) == value && !strings.ContainsFunc(value, unicode.IsControl)
}

func (proof RegistrationProof) valid() bool {
	return nonzeroDigest(proof.State) && nonzeroDigest(proof.Browser) && proof.State != proof.Browser
}

func (intent RegistrationConnectIntent) valid() bool {
	return intent.InstallationID > 0 && nonzeroDigest(intent.RequestDigest)
}

func nonzeroDigest(digest [sha256.Size]byte) bool { return digest != [sha256.Size]byte{} }

func exchangeDeadline(now, expiresAt time.Time) time.Time {
	deadline := now.Add(RegistrationExchangeWindow)
	if expiresAt.Before(deadline) {
		return expiresAt
	}
	return deadline
}

func (credentials ProtectedRegistrationCredentials) clone() ProtectedRegistrationCredentials {
	credentials.Ciphertext = slices.Clone(credentials.Ciphertext)
	return credentials
}
