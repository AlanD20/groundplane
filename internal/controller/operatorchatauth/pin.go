package operatorchatauth

import (
	"context"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// PINBrowserLifetime is the maximum life of a device credential and its cookie.
const PINBrowserLifetime = 90 * 24 * time.Hour

const (
	pinIterations   = 600_000
	maxPINFailures  = 13
	maxPINDelay     = time.Hour
	maxPINComputes  = 4
	pinBrowserScope = "pin-browsers/"
)

type pinCredential struct {
	BrowserHash   string            `json:"browser_hash"`
	Salt          [16]byte          `json:"salt"`
	Verifier      [sha256.Size]byte `json:"verifier"`
	ExpiresAt     time.Time         `json:"expires_at"`
	Failures      uint8             `json:"failures"`
	NextAttemptAt time.Time         `json:"next_attempt_at"`
}

func validPIN(pin string) bool {
	if len(pin) < 8 || len(pin) > 12 {
		return false
	}
	for i := range len(pin) {
		if pin[i] < '0' || pin[i] > '9' {
			return false
		}
	}
	return true
}

func (credential *pinCredential) active(now time.Time) bool {
	return credential != nil && credential.Failures <= maxPINFailures && now.Before(credential.ExpiresAt)
}

func pinVerifier(browserToken, pin string, salt [16]byte) ([sha256.Size]byte, error) {
	// The fixed-length browser token is a secret input as well as a lookup
	// credential. A copy of the verifier database alone cannot check a PIN.
	derived, err := pbkdf2.Key(sha256.New, browserToken+pin, salt[:], pinIterations, sha256.Size)
	if err != nil {
		return [sha256.Size]byte{}, errs.New(errs.KindInternal, "Could not derive the operator PIN verifier")
	}
	defer clear(derived)
	return [sha256.Size]byte(derived), nil
}

// EnrollPIN atomically consumes a scoped invitation and establishes the only
// browser credential that can use this PIN.
func (service *Service) EnrollPIN(ctx context.Context, invitation, pin string) (Session, string, error) {
	if !validToken(invitation) {
		return Session{}, "", invalidInvitation()
	}
	if !validPIN(pin) {
		return Session{}, "", errs.New(errs.KindValidationFailed, "Enter a PIN with 8 to 12 digits")
	}
	hash := opaqueTokenHash(invitation)
	browserToken := opaqueToken()
	device := pinCredential{BrowserHash: opaqueTokenHash(browserToken)}
	browserKey := pinBrowserScope + device.BrowserHash
	var prepared bool
	for range maxCASAttempts {
		invitations, revision, err := readRecord[map[string]invitationRecord](ctx, service.store, invitesKey)
		if err != nil {
			return Session{}, "", err
		}
		invite, ok := invitations[hash]
		if !ok || !service.now().Before(invite.ExpiresAt) {
			return Session{}, "", invalidInvitation()
		}
		if !prepared {
			if err := service.computePIN(ctx, &device, browserToken, pin); err != nil {
				return Session{}, "", err
			}
			prepared = true
		}
		now := service.now().UTC()
		if !now.Before(invite.ExpiresAt) {
			return Session{}, "", invalidInvitation()
		}
		device.ExpiresAt = now.Add(PINBrowserLifetime)
		invite.User.PIN = &device
		rawUser, err := encodeRecord(invite.User)
		if err != nil {
			return Session{}, "", err
		}
		delete(invitations, hash)
		rawInvites, err := encodeRecord(invitations)
		if err != nil {
			return Session{}, "", err
		}
		key := operatorKey(invite.User.ID)
		applied, err := service.store.Apply(ctx,
			map[string]int64{invitesKey: revision, key: 0, browserKey: 0},
			map[string][]byte{invitesKey: rawInvites, key: rawUser, browserKey: []byte(invite.User.ID)},
		)
		if err != nil {
			return Session{}, "", err
		}
		if applied {
			return service.newSession(invite.User.ID), browserToken, nil
		}
	}
	return Session{}, "", concurrentChange()
}

func (service *Service) computePIN(ctx context.Context, device *pinCredential, token, pin string) error {
	if err := service.acquirePINWork(ctx); err != nil {
		return err
	}
	defer service.releasePINWork()
	if _, err := rand.Read(device.Salt[:]); err != nil {
		return errs.New(errs.KindInternal, "Could not initialize the operator PIN verifier")
	}
	var err error
	device.Verifier, err = pinVerifier(token, pin, device.Salt)
	if err != nil {
		return err
	}
	return ctx.Err()
}

// LoginPIN requires both the trusted device token and a PIN. A persistent CAS
// reserves each usable guess before the verifier runs, including across restart.
func (service *Service) LoginPIN(ctx context.Context, browserToken, pin string) (Session, error) {
	if !validToken(browserToken) || !validPIN(pin) {
		return Session{}, invalidPIN()
	}
	hash := opaqueTokenHash(browserToken)
	browserKey := pinBrowserScope + hash
	browser, browserRevision, err := service.store.Get(ctx, browserKey)
	if err != nil {
		return Session{}, err
	}
	id := string(browser)
	if browserRevision == 0 || !validToken(id) {
		return Session{}, invalidPIN()
	}
	if err := service.acquirePINWork(ctx); err != nil {
		return Session{}, err
	}
	defer service.releasePINWork()
	reserved, err := service.reservePINAttempt(ctx, id, hash, browserKey, browserRevision)
	if err != nil {
		return Session{}, err
	}
	derived, err := pinVerifier(browserToken, pin, reserved.Salt)
	defer clear(derived[:])
	if err != nil {
		return Session{}, err
	}
	if err := ctx.Err(); err != nil {
		return Session{}, err
	}
	if subtle.ConstantTimeCompare(derived[:], reserved.Verifier[:]) != 1 {
		return Session{}, invalidPIN()
	}
	return service.finishPINAttempt(ctx, id, browserKey, browserRevision, reserved)
}

func (service *Service) reservePINAttempt(ctx context.Context, id, hash, browserKey string,
	browserRevision int64,
) (pinCredential, error) {
	key := operatorKey(id)
	for range maxCASAttempts {
		user, revision, err := readRecord[operator](ctx, service.store, key)
		if err != nil {
			return pinCredential{}, err
		}
		now := service.now().UTC()
		if revision == 0 || !user.active(id, now) || !user.PIN.active(now) ||
			user.PIN.BrowserHash != hash || now.Before(user.PIN.NextAttemptAt) {
			return pinCredential{}, invalidPIN()
		}
		user.PIN.Failures = min(user.PIN.Failures+1, maxPINFailures)
		delay := min(time.Second<<uint(user.PIN.Failures-1), maxPINDelay)
		user.PIN.NextAttemptAt = now.Add(delay)
		applied, err := service.writePINAttempt(ctx, key, revision, browserKey, browserRevision, user)
		if err != nil {
			return pinCredential{}, err
		}
		if applied {
			return *user.PIN, nil
		}
	}
	return pinCredential{}, concurrentChange()
}

func (service *Service) finishPINAttempt(ctx context.Context, id, browserKey string, browserRevision int64,
	reserved pinCredential,
) (Session, error) {
	key := operatorKey(id)
	user, revision, err := readRecord[operator](ctx, service.store, key)
	if err != nil {
		return Session{}, err
	}
	now := service.now()
	if revision == 0 || !user.active(id, now) || user.PIN == nil || *user.PIN != reserved {
		return Session{}, invalidPIN()
	}
	user.PIN.Failures = 0
	user.PIN.NextAttemptAt = time.Time{}
	applied, err := service.writePINAttempt(ctx, key, revision, browserKey, browserRevision, user)
	if err != nil {
		return Session{}, err
	}
	if !applied {
		return Session{}, invalidPIN()
	}
	return service.newSession(id), nil
}

func (service *Service) writePINAttempt(ctx context.Context, key string, revision int64, browserKey string,
	browserRevision int64, user operator,
) (bool, error) {
	raw, err := encodeRecord(user)
	if err != nil {
		return false, err
	}
	return service.store.Apply(ctx, map[string]int64{key: revision, browserKey: browserRevision}, map[string][]byte{key: raw})
}

func (service *Service) acquirePINWork(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case service.pinWork <- struct{}{}:
		return nil
	default:
		return errs.New(errs.KindRequestUnavailable, "PIN sign-in is busy. Try again.")
	}
}

func (service *Service) releasePINWork() { <-service.pinWork }

func invalidPIN() error {
	return errs.New(errs.KindRequestForbidden, "The browser or PIN could not be verified")
}
