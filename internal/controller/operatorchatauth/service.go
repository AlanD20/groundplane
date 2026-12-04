// Package operatorchatauth owns browser and CLI identity for AI Chat on the
// trusted private Console.
package operatorchatauth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlanD20/groundplane/internal/common/controllerendpoint"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	BrowserLifetime = 90 * 24 * time.Hour
	cliLifetime     = 15 * time.Minute
	maxBrowsers     = 1024
	maxCLISessions  = 256
	maxCASAttempts  = 5
	browsersKey     = "browsers"
)

type Store interface {
	// Get returns nil and revision 0 for an absent key.
	Get(ctx context.Context, key string) (value []byte, revision int64, err error)
	// Apply compares every revision and makes every change in a single transaction.
	// A revision of 0 matches an absent key. A nil value deletes a key.
	Apply(ctx context.Context, checks map[string]int64, changes map[string][]byte) (bool, error)
}

type HostInventory func(context.Context) ([]operatorchat.Host, error)

type Session struct {
	Credential string
	OperatorID string
	ExpiresAt  time.Time
}

type Service struct {
	store  Store
	hosts  HostInventory
	origin atomic.Pointer[string]
	now    func() time.Time

	mu          sync.Mutex
	cliSessions map[string]cliSession
}

func New(ctx context.Context, rawOrigin string, store Store, hosts HostInventory) (*Service, error) {
	if store == nil || hosts == nil {
		return nil, errs.New(errs.KindInternal, "AI Chat requires a browser session store and Host inventory")
	}
	service := &Service{
		store: store, hosts: hosts, now: time.Now,
		cliSessions: make(map[string]cliSession),
	}
	if rawOrigin == "" {
		if err := service.loadOrigin(ctx); err != nil {
			return nil, err
		}
	} else {
		origin, err := canonicalHTTPSOrigin(rawOrigin)
		if err != nil {
			return nil, err
		}
		service.origin.Store(&origin)
	}
	return service, nil
}

func canonicalHTTPSOrigin(raw string) (origin string, err error) {
	parsed, err := url.Parse(raw)
	if err != nil ||
		parsed.Scheme != "https" ||
		parsed.User != nil ||
		parsed.Host == "" ||
		strings.HasPrefix(parsed.Host, "[") ||
		parsed.RawQuery != "" ||
		parsed.ForceQuery ||
		parsed.Fragment != "" ||
		strings.Contains(raw, "#") ||
		parsed.RawPath != "" ||
		(parsed.Path != "" && parsed.Path != "/") {
		return "", invalidOrigin()
	}
	hostname := strings.ToLower(parsed.Hostname())
	if address, err := netip.ParseAddr(hostname); err == nil {
		if !address.Is4() || !(address.IsPrivate() || address.IsLoopback() || controllerendpoint.IsTailnet(address)) {
			return "", invalidOrigin()
		}
	} else if !validOriginHostname(hostname) {
		return "", invalidOrigin()
	}
	origin = "https://" + hostname
	if port := parsed.Port(); port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number <= 0 || number > 65535 {
			return "", invalidOrigin()
		}
		if number != 443 {
			origin += ":" + strconv.Itoa(number)
		}
	}
	return origin, nil
}

func validOriginHostname(hostname string) bool {
	if hostname == "" || len(hostname) > 253 {
		return false
	}
	for _, label := range strings.Split(hostname, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
	}
	for _, character := range hostname {
		if !(character >= 'a' && character <= 'z' || character >= '0' && character <= '9' || character == '.' || character == '-') {
			return false
		}
	}
	return true
}

func invalidOrigin() error {
	return errs.New(
		errs.KindValidationFailed,
		"AI Chat requires a private HTTPS Console origin with a hostname or a supported private IPv4 address",
	)
}

func (service *Service) Origin() string {
	if origin := service.origin.Load(); origin != nil {
		return *origin
	}
	return ""
}

func opaqueToken() string {
	var raw [sha256.Size]byte
	_, _ = rand.Read(raw[:])
	return base64.RawURLEncoding.EncodeToString(raw[:])
}

func sessionFingerprint(credential string) string {
	if len(credential) != base64.RawURLEncoding.EncodedLen(sha256.Size) {
		return ""
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(credential)
	defer clear(decoded)
	if err != nil || len(decoded) != sha256.Size || base64.RawURLEncoding.EncodeToString(decoded) != credential {
		return ""
	}
	hash := sha256.Sum256([]byte(credential))
	return base64.RawURLEncoding.EncodeToString(hash[:])
}

func sessionRequired() error {
	return errs.New(errs.KindRequestForbidden, "An AI Chat browser session is required")
}

func readBrowsers(ctx context.Context, store Store) (map[string]time.Time, int64, error) {
	raw, revision, err := store.Get(ctx, browsersKey)
	if err != nil {
		return nil, 0, err
	}
	browsers := make(map[string]time.Time)
	if revision != 0 && (json.Unmarshal(raw, &browsers) != nil || browsers == nil || len(browsers) > maxBrowsers) {
		return nil, 0, errs.New(errs.KindInternal, "AI Chat browser session state is invalid")
	}
	return browsers, revision, nil
}
