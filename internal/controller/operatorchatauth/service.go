// Package operatorchatauth owns operator enrollment, passkeys, and chat sessions.
package operatorchatauth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/go-webauthn/webauthn/protocol"
	"github.com/go-webauthn/webauthn/webauthn"
)

const (
	inviteLifetime   = 15 * time.Minute
	ceremonyLifetime = 5 * time.Minute
	idleLifetime     = 30 * time.Minute
	sessionLifetime  = 8 * time.Hour
	maxInvites       = 64
	maxCeremonies    = 256
	maxSessions      = 256
	maxCASAttempts   = 5
	invitesKey       = "invites"
)

type Store interface {
	// Get returns nil and revision 0 for an absent key.
	Get(ctx context.Context, key string) (value []byte, revision int64, err error)
	// Apply compares every revision and makes every change in a single transaction.
	// A revision of 0 matches an absent key. A nil value deletes a key.
	Apply(ctx context.Context, checks map[string]int64, changes map[string][]byte) (bool, error)
}

type HostInventory func(context.Context) ([]operatorchat.Host, error)

type Grant struct {
	AllowResources bool
	CanWrite       bool
	HostIDs        []string
	// Nil grants global resource access. Named grants retain stable Tenant IDs.
	TenantIDs []string
}

type Invite struct {
	Secret     string
	OperatorID string
	ExpiresAt  time.Time
}

type Ceremony struct {
	ID        string
	Options   json.RawMessage
	ExpiresAt time.Time
}

type Session struct {
	Credential string
	OperatorID string
	ExpiresAt  time.Time
}

type Service struct {
	store   Store
	hosts   HostInventory
	origin  string
	passkey *webauthn.WebAuthn
	pinWork chan struct{}
	now     func() time.Time

	mu       sync.Mutex
	enroll   map[string]ceremonyRecord
	logins   map[string]ceremonyRecord
	sessions map[[sha256.Size]byte]sessionRecord
}

type hostBinding struct {
	ID         string `json:"id"`
	Generation uint64 `json:"generation"`
}

type operator struct {
	ID             string               `json:"id"`
	Label          string               `json:"label"`
	AllowResources bool                 `json:"allow_resources"`
	CanWrite       bool                 `json:"can_write"`
	Hosts          []hostBinding        `json:"hosts,omitempty"`
	TenantIDs      []string             `json:"tenant_ids"`
	Credential     *webauthn.Credential `json:"credential,omitempty"`
	PIN            *pinCredential       `json:"pin,omitempty"`
	Revoked        bool                 `json:"revoked,omitempty"`
}

func (user *operator) WebAuthnID() []byte          { return []byte(user.ID) }
func (user *operator) WebAuthnName() string        { return user.Label }
func (user *operator) WebAuthnDisplayName() string { return user.Label }
func (user *operator) WebAuthnCredentials() []webauthn.Credential {
	if user.Credential == nil {
		return nil
	}
	return []webauthn.Credential{*user.Credential}
}

func New(rawOrigin string, store Store, hosts HostInventory) (*Service, error) {
	origin, hostname, err := canonicalHTTPSOrigin(rawOrigin)
	if err != nil {
		return nil, err
	}
	if store == nil || hosts == nil {
		return nil, errs.New(errs.KindInternal, "Operator chat requires an authentication store and Host inventory")
	}
	timeout := webauthn.TimeoutConfig{Enforce: true, Timeout: ceremonyLifetime, TimeoutUVD: ceremonyLifetime}
	passkey, err := webauthn.New(&webauthn.Config{
		RPDisplayName:               "Groundplane",
		RPID:                        hostname,
		RPOrigins:                   []string{origin},
		RPTopOriginVerificationMode: protocol.TopOriginExplicitVerificationMode,
		Timeouts:                    webauthn.TimeoutsConfig{Login: timeout, Registration: timeout},
	})
	if err != nil {
		return nil, errs.New(errs.KindValidationFailed, "Operator chat passkey origin is invalid")
	}
	return &Service{
		store: store, hosts: hosts, origin: origin, passkey: passkey, now: time.Now,
		pinWork: make(chan struct{}, maxPINComputes),
		enroll:  make(map[string]ceremonyRecord), logins: make(map[string]ceremonyRecord),
		sessions: make(map[[sha256.Size]byte]sessionRecord),
	}, nil
}

func canonicalHTTPSOrigin(raw string) (origin, hostname string, err error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "https" || parsed.User != nil || parsed.Host == "" ||
		parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(raw, "#") ||
		parsed.RawPath != "" || (parsed.Path != "" && parsed.Path != "/") {
		return "", "", invalidOrigin()
	}
	hostname = strings.ToLower(parsed.Hostname())
	if hostname == "" || len(hostname) > 253 || net.ParseIP(hostname) != nil {
		return "", "", invalidOrigin()
	}
	for _, label := range strings.Split(hostname, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", "", invalidOrigin()
		}
	}
	for _, character := range hostname {
		if !(character >= 'a' && character <= 'z' || character >= '0' && character <= '9' || character == '.' || character == '-') {
			return "", "", invalidOrigin()
		}
	}
	origin = "https://" + hostname
	if port := parsed.Port(); port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number <= 0 || number > 65535 {
			return "", "", invalidOrigin()
		}
		if number != 443 {
			origin += ":" + strconv.Itoa(number)
		}
	}
	return origin, hostname, nil
}

func invalidOrigin() error {
	return errs.New(
		errs.KindValidationFailed,
		"Operator chat passkeys require a configured HTTPS Console origin with a DNS hostname",
	)
}

func (service *Service) Origin() string { return service.origin }

func (service *Service) grantedHosts(ctx context.Context, requested []string) ([]hostBinding, error) {
	if len(requested) > 128 {
		return nil, errs.New(errs.KindValidationFailed, "Too many Hosts in the operator grant")
	}
	if len(requested) == 0 {
		return nil, nil
	}
	inventory, err := service.hosts(ctx)
	if err != nil {
		return nil, err
	}
	granted := make([]hostBinding, 0, len(requested))
	for _, id := range requested {
		if id == "" || slices.ContainsFunc(granted, func(host hostBinding) bool { return host.ID == id }) {
			return nil, errs.New(errs.KindValidationFailed, "The operator grant contains an invalid or duplicate Host")
		}
		index := slices.IndexFunc(inventory, func(host operatorchat.Host) bool { return host.ID == id })
		if index == -1 {
			return nil, errs.New(errs.KindValidationFailed, "A Host in the operator grant is unavailable")
		}
		granted = append(granted, hostBinding{ID: id, Generation: inventory[index].Generation})
	}
	return granted, nil
}

func validLabel(label string) bool {
	return label != "" && utf8.ValidString(label) && utf8.RuneCountInString(label) <= 80 &&
		strings.IndexFunc(label, unicode.IsControl) == -1
}

func operatorKey(id string) string { return "operators/" + id }

func opaqueToken() string {
	var bytes [32]byte
	_, _ = rand.Read(bytes[:])
	return base64.RawURLEncoding.EncodeToString(bytes[:])
}

func validToken(token string) bool {
	if len(token) != base64.RawURLEncoding.EncodedLen(32) {
		return false
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(token)
	return err == nil && len(decoded) == 32
}

func authenticationRequired() error {
	return errs.New(errs.KindRequestForbidden, "Operator chat authentication is required")
}

func invalidPasskey() error {
	return errs.New(errs.KindRequestForbidden, "The passkey could not be verified. Start a new attempt.")
}

func concurrentChange() error {
	return errs.New(errs.KindRequestUnavailable, "Operator chat authentication changed. Try again.")
}

func readRecord[T any](ctx context.Context, store Store, key string) (value T, revision int64, err error) {
	raw, revision, err := store.Get(ctx, key)
	if err != nil {
		return value, 0, err
	}
	if revision != 0 && json.Unmarshal(raw, &value) != nil {
		return value, 0, errs.New(errs.KindInternal, "Operator chat authentication state is invalid")
	}
	return value, revision, nil
}

func encodeRecord[T any](value T) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, errs.New(errs.KindInternal, "Operator chat authentication state could not be encoded")
	}
	return raw, nil
}
