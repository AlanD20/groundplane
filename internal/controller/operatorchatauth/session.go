package operatorchatauth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type cliSession struct {
	parent    string
	expiresAt time.Time
}

// OpenBrowser establishes isolated ownership for a browser using the trusted
// private Console. The durable registry holds only fingerprints and expiries.
func (service *Service) OpenBrowser(ctx context.Context) (Session, error) {
	credential := opaqueToken()
	id := sessionFingerprint(credential)
	now := service.now().UTC()
	expires := now.Add(BrowserLifetime)
	for range maxCASAttempts {
		if err := ctx.Err(); err != nil {
			return Session{}, err
		}
		browsers, revision, err := readBrowsers(ctx, service.store)
		if err != nil {
			return Session{}, err
		}
		for hash, expiry := range browsers {
			if !now.Before(expiry) {
				delete(browsers, hash)
			}
		}
		if len(browsers) >= maxBrowsers {
			return Session{}, errs.New(errs.KindRequestUnavailable, "AI Chat browser session capacity reached")
		}
		if _, exists := browsers[id]; exists {
			return Session{}, errs.New(errs.KindStateConflict, "AI Chat could not allocate a unique browser session")
		}
		browsers[id] = expires
		raw, err := json.Marshal(browsers)
		if err != nil {
			return Session{}, errs.New(errs.KindInternal, "AI Chat browser session state could not be encoded")
		}
		written, err := service.store.Apply(ctx,
			map[string]int64{browsersKey: revision},
			map[string][]byte{browsersKey: raw},
		)
		if err != nil {
			return Session{}, err
		}
		if written {
			return Session{Credential: credential, OperatorID: id, ExpiresAt: expires}, nil
		}
	}
	return Session{}, errs.New(errs.KindRequestUnavailable, "AI Chat browser session state changed. Try again.")
}

// ValidateBrowser confirms a durable browser credential without granting a
// CLI bearer access to browser session bootstrap or reading host inventory.
func (service *Service) ValidateBrowser(ctx context.Context, credential string) error {
	_, err := service.browserExpiry(ctx, sessionFingerprint(credential))
	return err
}

// IssueCLISession allows the CLI to use only the parent browser ownership. A
// CLI credential is never a browser credential and cannot issue another token.
func (service *Service) IssueCLISession(ctx context.Context, parentCredential string) (Session, error) {
	parent := sessionFingerprint(parentCredential)
	parentExpiry, err := service.browserExpiry(ctx, parent)
	if err != nil {
		return Session{}, err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	now := service.now()
	if !now.Before(parentExpiry) {
		return Session{}, sessionRequired()
	}
	for hash, session := range service.cliSessions {
		if !now.Before(session.expiresAt) {
			delete(service.cliSessions, hash)
		}
	}
	if len(service.cliSessions) >= maxCLISessions {
		return Session{}, errs.New(errs.KindRequestUnavailable, "AI Chat CLI session capacity reached")
	}
	credential := opaqueToken()
	hash := sessionFingerprint(credential)
	if _, exists := service.cliSessions[hash]; exists {
		return Session{}, errs.New(errs.KindStateConflict, "AI Chat could not allocate a unique CLI session")
	}
	expires := now.Add(cliLifetime)
	if parentExpiry.Before(expires) {
		expires = parentExpiry
	}
	service.cliSessions[hash] = cliSession{parent: parent, expiresAt: expires}
	return Session{Credential: credential, OperatorID: parent, ExpiresAt: expires}, nil
}

func (service *Service) Authorize(ctx context.Context, credential string) (operatorchat.Authority, error) {
	hash := sessionFingerprint(credential)
	if hash == "" {
		return operatorchat.Authority{}, sessionRequired()
	}
	service.mu.Lock()
	child, isCLI := service.cliSessions[hash]
	service.mu.Unlock()
	owner := hash
	if isCLI {
		owner = child.parent
	}
	if _, err := service.browserExpiry(ctx, owner); err != nil {
		return operatorchat.Authority{}, err
	}
	if isCLI {
		service.mu.Lock()
		current, exists := service.cliSessions[hash]
		active := exists && current == child && service.now().Before(child.expiresAt)
		service.mu.Unlock()
		if !active {
			return operatorchat.Authority{}, sessionRequired()
		}
	}
	return service.authority(ctx, owner)
}

func (service *Service) authority(ctx context.Context, owner string) (operatorchat.Authority, error) {
	hosts, err := service.hosts(ctx)
	if err != nil {
		return operatorchat.Authority{}, err
	}
	hosts = slices.Clone(hosts)
	slices.SortFunc(hosts, func(a, b operatorchat.Host) int { return strings.Compare(a.ID, b.ID) })
	scope, err := json.Marshal(struct {
		Browser string
		Hosts   []operatorchat.Host
	}{owner, hosts})
	if err != nil {
		return operatorchat.Authority{}, errs.New(errs.KindInternal, "AI Chat access state is invalid")
	}
	revision := sha256.Sum256(scope)
	return operatorchat.Authority{
		OperatorID: owner, CanWrite: true, Revision: hex.EncodeToString(revision[:]), Hosts: hosts,
	}, nil
}

func (service *Service) RevokeCLISession(_ context.Context, credential string) error {
	hash := sessionFingerprint(credential)
	if hash == "" {
		return nil
	}
	service.mu.Lock()
	delete(service.cliSessions, hash)
	service.mu.Unlock()
	return nil
}

func (service *Service) browserExpiry(ctx context.Context, hash string) (time.Time, error) {
	if hash == "" {
		return time.Time{}, sessionRequired()
	}
	browsers, _, err := readBrowsers(ctx, service.store)
	if err != nil {
		return time.Time{}, err
	}
	expires := browsers[hash]
	if !service.now().Before(expires) {
		return time.Time{}, sessionRequired()
	}
	return expires, nil
}
