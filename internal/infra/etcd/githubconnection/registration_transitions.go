package githubconnection

import (
	"crypto/sha256"
	"crypto/subtle"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type RegistrationCallback struct {
	Identity       RegistrationIdentity
	Proof          RegistrationProof
	ManifestDigest [sha256.Size]byte
	AttemptID      string
	At             time.Time
}

// ClaimExchange is the single-flight grant. The caller must commit the
// successor with the current record revision before sending the code to GitHub.
// A claimed or abandoned exchange can never return to an available state.
func (record Registration) ClaimExchange(input RegistrationCallback) (Registration, error) {
	if err := record.transition(input.Identity, input.At); err != nil {
		return Registration{}, err
	}
	if record.Phase != RegistrationAwaitingGitHub || record.Proof == nil || !input.At.Before(record.ExpiresAt) {
		return Registration{}, registrationConflict()
	}
	if record.ManifestDigest != input.ManifestDigest || !record.MatchesBrowserReturn(input.Proof, input.At) {
		return Registration{}, errs.New(errs.KindRequestForbidden, "GitHub App registration callback is invalid")
	}
	if ids.Validate(ids.KindOperation, input.AttemptID) != nil {
		return Registration{}, errs.New(errs.KindValidationFailed, "GitHub App exchange attempt is invalid")
	}
	next := record.finish(RegistrationExchanging, input.At)
	next.Exchange = &RegistrationExchange{
		AttemptID: input.AttemptID, Until: exchangeDeadline(input.At, record.ExpiresAt),
	}
	return next, nil
}

func (record Registration) redeemLaunch(
	identity RegistrationIdentity,
	digest [sha256.Size]byte,
	proof RegistrationProof,
	at time.Time,
) (Registration, error) {
	if err := record.transition(identity, at); err != nil {
		return Registration{}, err
	}
	if record.Launch == nil || !at.Before(record.ExpiresAt) || !proof.valid() ||
		subtle.ConstantTimeCompare(record.Launch.Digest[:], digest[:]) != 1 {
		return Registration{}, registrationConflict()
	}
	next := record.finish(RegistrationAwaitingGitHub, at)
	next.Proof = &proof
	return next, nil
}

func matchesRegistrationProof(expected, offered RegistrationProof) bool {
	state := subtle.ConstantTimeCompare(expected.State[:], offered.State[:])
	browser := subtle.ConstantTimeCompare(expected.Browser[:], offered.Browser[:])
	return state&browser == 1
}

// MatchesBrowserReturn authenticates the same browser for a scoped status
// continuation. Only ClaimExchange can grant a provider request.
func (record Registration) MatchesBrowserReturn(proof RegistrationProof, at time.Time) bool {
	if record.Proof == nil || !recordcodec.IsCanonicalUTC(at) || at.Before(record.UpdatedAt) ||
		!at.Before(record.ExpiresAt) {
		return false
	}
	switch record.Phase {
	case RegistrationAwaitingGitHub,
		RegistrationExchanging,
		RegistrationAwaitingInstallation,
		RegistrationExchangeUnknown:
		return matchesRegistrationProof(*record.Proof, proof)
	default:
		return false
	}
}

// StageApp retains a protected result only for the exact remaining exchange.
// The adapter must seal the credentials with the exact embedded binding and
// discard the raw provider response before handing the successor to storage.
func (record Registration) StageApp(
	identity RegistrationIdentity, credentials ProtectedRegistrationCredentials, at time.Time,
) (Registration, error) {
	if err := record.transition(identity, at); err != nil {
		return Registration{}, err
	}
	if record.Phase != RegistrationExchanging || !at.Before(record.Exchange.Until) ||
		credentials.Binding.AttemptID != record.Exchange.AttemptID {
		return Registration{}, registrationConflict()
	}
	if !record.validCredentials(credentials) {
		return Registration{}, errs.New(errs.KindStateConflict, "GitHub App does not match the reviewed registration")
	}
	next := record.finish(RegistrationAwaitingInstallation, at)
	protected := credentials.clone()
	next.Credentials = &protected
	return next, nil
}

// MarkExchangeUnknown retains the outcome of a provider request whose result
// cannot be proved. It never creates a second exchange grant.
func (record Registration) MarkExchangeUnknown(
	identity RegistrationIdentity, attemptID string, at time.Time,
) (Registration, error) {
	if err := record.transition(identity, at); err != nil {
		return Registration{}, err
	}
	if record.Phase != RegistrationExchanging || record.Exchange.AttemptID != attemptID {
		return Registration{}, registrationConflict()
	}
	return record.finish(RegistrationExchangeUnknown, at), nil
}

// VerifiedRegistrationInstallation comes only from the server's live GitHub
// inventory for the staged App. The adapter verifies repository access and the
// installation permissions before constructing this proof.
type VerifiedRegistrationInstallation struct {
	AppID          int64
	InstallationID int64
	Account        RegistrationGitHubAccount
	Suspended      bool
	VerifiedAt     time.Time
}

// Connect prepares the non-secret completion receipt. The owning transaction
// must publish the exact verified Connection and replace this record together.
func (record Registration) Connect(
	identity RegistrationIdentity,
	installation VerifiedRegistrationInstallation,
	receipt RegistrationReceipt,
	at time.Time,
) (Registration, error) {
	if err := record.transition(identity, at); err != nil {
		return Registration{}, err
	}
	if record.Phase != RegistrationAwaitingInstallation || !at.Before(record.ExpiresAt) {
		return Registration{}, registrationConflict()
	}
	app := record.Credentials.Binding.App
	if !receipt.Intent.valid() || ids.Validate(IDKind, receipt.ConnectionID) != nil ||
		installation.AppID != app.ID || installation.InstallationID != receipt.Intent.InstallationID ||
		!installation.Account.valid() || !app.Owner.matches(installation.Account) || installation.Suspended ||
		!recordcodec.IsCanonicalUTC(installation.VerifiedAt) || installation.VerifiedAt.Before(record.UpdatedAt) ||
		installation.VerifiedAt.After(at) {
		return Registration{}, errs.New(
			errs.KindStateConflict,
			"GitHub App installation does not match the registration",
		)
	}
	next := record.finish(RegistrationConnected, at)
	next.Receipt = &receipt
	return next, nil
}

// ReplayConnection returns the existing receipt only for the exact scoped
// Connect request. A completed replay needs no decryption or provider call.
func (record Registration) ReplayConnection(
	identity RegistrationIdentity, intent RegistrationConnectIntent,
) (RegistrationReceipt, bool, error) {
	if err := record.checkOwner(identity); err != nil {
		return RegistrationReceipt{}, false, err
	}
	if record.Phase != RegistrationConnected {
		return RegistrationReceipt{}, false, nil
	}
	if record.Receipt.Intent != intent {
		return RegistrationReceipt{}, false, registrationConflict()
	}
	return *record.Receipt, true, nil
}

// Cancel removes local pending state. An outstanding uncertain provider call
// belongs to the exchange owner or the deadline recovery path.
func (record Registration) Cancel(identity RegistrationIdentity, at time.Time) (Registration, error) {
	if err := record.transition(identity, at); err != nil {
		return Registration{}, err
	}
	if record.Phase != RegistrationAwaitingGitHub && record.Phase != RegistrationAwaitingInstallation ||
		!at.Before(record.ExpiresAt) {
		return Registration{}, registrationConflict()
	}
	return record.finish(RegistrationCancelled, at), nil
}

// Expire clears local setup, including protected material. A stranded
// exchange becomes unknown at its own deadline even if setup has time left.
func (record Registration) Expire(identity RegistrationIdentity, at time.Time) (Registration, error) {
	if err := record.transition(identity, at); err != nil {
		return Registration{}, err
	}
	switch record.Phase {
	case RegistrationExchanging:
		if !at.Before(record.Exchange.Until) {
			return record.finish(RegistrationExchangeUnknown, at), nil
		}
	case RegistrationAwaitingGitHub, RegistrationAwaitingInstallation:
		if !at.Before(record.ExpiresAt) {
			return record.finish(RegistrationExpired, at), nil
		}
	case RegistrationExchangeUnknown:
		if record.Proof != nil && !at.Before(record.ExpiresAt) {
			return record.finish(RegistrationExchangeUnknown, at), nil
		}
	}
	return Registration{}, registrationConflict()
}

func (record Registration) transition(identity RegistrationIdentity, at time.Time) error {
	if err := record.checkOwner(identity); err != nil {
		return err
	}
	if !recordcodec.IsCanonicalUTC(at) || at.Before(record.UpdatedAt) {
		return registrationConflict()
	}
	return nil
}

func (record Registration) checkOwner(identity RegistrationIdentity) error {
	if identity != record.Identity {
		return errs.New(errs.KindRequestForbidden, "GitHub App registration does not belong to this scope")
	}
	return record.Validate()
}

func (record Registration) finish(phase RegistrationPhase, at time.Time) Registration {
	record.Phase, record.UpdatedAt = phase, at
	switch phase {
	case RegistrationExchanging, RegistrationAwaitingInstallation:
		// Both phases stay resumable until the original registration expires.
	case RegistrationExchangeUnknown:
		if !at.Before(record.ExpiresAt) {
			record.Proof = nil
		}
	default:
		record.Proof = nil
	}
	record.Exchange, record.Credentials, record.Receipt = nil, nil, nil
	record.Launch = nil
	return record
}

func registrationConflict() error {
	return errs.New(errs.KindStateConflict, "GitHub App registration is no longer available for this action")
}
