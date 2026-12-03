package operatorchatauth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type sessionRecord struct {
	OperatorID string
	ExpiresAt  time.Time
	LastSeen   time.Time
	Parent     [sha256.Size]byte
}

func (session sessionRecord) active(now time.Time) bool {
	return now.Before(session.ExpiresAt) && now.Before(session.LastSeen.Add(idleLifetime))
}

func (service *Service) newSession(id string) Session {
	now := service.now()
	session := Session{Credential: opaqueToken(), OperatorID: id, ExpiresAt: now.Add(sessionLifetime)}
	fingerprint := sha256.Sum256([]byte(session.Credential))

	service.mu.Lock()
	defer service.mu.Unlock()
	var oldest [sha256.Size]byte
	var lastSeen time.Time
	for hash, record := range service.sessions {
		if !record.active(now) {
			delete(service.sessions, hash)
		} else if lastSeen.IsZero() || record.LastSeen.Before(lastSeen) {
			oldest, lastSeen = hash, record.LastSeen
		}
	}
	if len(service.sessions) >= maxSessions {
		delete(service.sessions, oldest)
	}
	service.sessions[fingerprint] = sessionRecord{OperatorID: id, ExpiresAt: session.ExpiresAt, LastSeen: now}
	return session
}

// IssueCLISession grants short-lived CLI access while the browser session
// remains active. A CLI token cannot mint a fresh CLI token.
func (service *Service) IssueCLISession(ctx context.Context, parentCredential string) (Session, error) {
	authority, err := service.Authorize(ctx, parentCredential)
	if err != nil {
		return Session{}, err
	}
	parent := sha256.Sum256([]byte(parentCredential))
	service.mu.Lock()
	defer service.mu.Unlock()
	record, ok := service.sessions[parent]
	now := service.now()
	if !ok || !record.active(now) || record.Parent != [sha256.Size]byte{} {
		return Session{}, authenticationRequired()
	}
	if len(service.sessions) >= maxSessions {
		return Session{}, errs.New(errs.KindRequestUnavailable, "chat authentication capacity reached")
	}
	session := Session{
		Credential: opaqueToken(),
		OperatorID: authority.OperatorID,
		ExpiresAt:  minTime(record.ExpiresAt, now.Add(15*time.Minute)),
	}
	fingerprint := sha256.Sum256([]byte(session.Credential))
	service.sessions[fingerprint] = sessionRecord{
		OperatorID: session.OperatorID,
		ExpiresAt:  session.ExpiresAt,
		LastSeen:   now,
		Parent:     parent,
	}
	return session, nil
}

func (service *Service) sessionActive(record sessionRecord, now time.Time) bool {
	if !record.active(now) {
		return false
	}
	if record.Parent == [sha256.Size]byte{} {
		return true
	}
	parent, ok := service.sessions[record.Parent]
	return ok && parent.active(now)
}

func (service *Service) Authorize(ctx context.Context, credential string) (operatorchat.Authority, error) {
	if !validToken(credential) {
		return operatorchat.Authority{}, authenticationRequired()
	}
	fingerprint := sha256.Sum256([]byte(credential))

	service.mu.Lock()
	session, ok := service.sessions[fingerprint]
	if ok && !service.sessionActive(session, service.now()) {
		delete(service.sessions, fingerprint)
		ok = false
	}
	service.mu.Unlock()
	if !ok {
		return operatorchat.Authority{}, authenticationRequired()
	}
	user, revision, err := readRecord[operator](ctx, service.store, operatorKey(session.OperatorID))
	if err != nil {
		return operatorchat.Authority{}, err
	}
	if revision == 0 || !user.active(session.OperatorID, service.now()) {
		_ = service.RevokeSession(ctx, credential)
		return operatorchat.Authority{}, authenticationRequired()
	}
	authority, err := service.effectiveAuthority(ctx, user)
	if err != nil {
		return operatorchat.Authority{}, err
	}

	service.mu.Lock()
	defer service.mu.Unlock()
	current, ok := service.sessions[fingerprint]
	now := service.now()
	if !ok || !service.sessionActive(current, now) {
		delete(service.sessions, fingerprint)
		return operatorchat.Authority{}, authenticationRequired()
	}
	current.LastSeen = now
	service.sessions[fingerprint] = current
	return authority, nil
}

func (service *Service) effectiveAuthority(ctx context.Context, user operator) (operatorchat.Authority, error) {
	tenants, err := canonicalTenantGrant(user.TenantIDs)
	if err != nil {
		return operatorchat.Authority{}, errs.New(errs.KindRequestForbidden, "Operator Tenant grant is invalid")
	}
	authority := operatorchat.Authority{OperatorID: user.ID, CanWrite: user.CanWrite, TenantIDs: tenants}
	var effective []operatorchat.Host
	if len(user.Hosts) != 0 {
		inventory, err := service.hosts(ctx)
		if err != nil {
			return operatorchat.Authority{}, err
		}
		for _, host := range inventory {
			binding := hostBinding{ID: host.ID, Generation: host.Generation}
			if slices.Contains(user.Hosts, binding) {
				effective = append(effective, host)
				authority.Hosts = append(authority.Hosts, host)
			}
		}
	}
	slices.SortFunc(
		effective,
		func(first, second operatorchat.Host) int { return strings.Compare(first.ID, second.ID) },
	)
	raw, err := encodeRecord(struct {
		Operator string
		Writes   bool
		Hosts    []operatorchat.Host
		Tenants  []string
	}{user.ID, user.CanWrite, effective, tenants})
	if err != nil {
		return operatorchat.Authority{}, err
	}
	fingerprint := sha256.Sum256(raw)
	authority.Revision = hex.EncodeToString(fingerprint[:])
	return authority, nil
}

func (service *Service) RevokeSession(_ context.Context, credential string) error {
	fingerprint := sha256.Sum256([]byte(credential))
	service.mu.Lock()
	delete(service.sessions, fingerprint)
	for hash, record := range service.sessions {
		if record.Parent == fingerprint {
			delete(service.sessions, hash)
		}
	}
	service.mu.Unlock()
	return nil
}

// RevokeOperator invalidates an issued invitation or revokes an enrolled
// operator. An administrator can issue a fresh invitation to restore access.
func (service *Service) RevokeOperator(ctx context.Context, operatorID string) error {
	if !validToken(operatorID) {
		return errs.New(errs.KindValidationFailed, "Operator ID is invalid")
	}
	key := operatorKey(operatorID)
	for range maxCASAttempts {
		user, operatorRevision, err := readRecord[operator](ctx, service.store, key)
		if err != nil {
			return err
		}
		invitations, invitesRevision, err := readRecord[map[string]invitationRecord](ctx, service.store, invitesKey)
		if err != nil {
			return err
		}
		changes := make(map[string][]byte)
		if operatorRevision != 0 && !user.Revoked {
			if user.PIN != nil {
				changes[pinBrowserScope+user.PIN.BrowserHash] = nil
			}
			user = operator{ID: user.ID, Revoked: true}
			changes[key], err = encodeRecord(user)
			if err != nil {
				return err
			}
		}
		for hash, invite := range invitations {
			if invite.User.ID == operatorID {
				delete(invitations, hash)
				changes[invitesKey], err = encodeRecord(invitations)
				if err != nil {
					return err
				}
				break
			}
		}
		// Compare both revisions even when no change is needed. A concurrent
		// registration can move the operator from the invite record to its own key.
		applied, err := service.store.Apply(
			ctx,
			map[string]int64{key: operatorRevision, invitesKey: invitesRevision},
			changes,
		)
		if err != nil {
			return err
		}
		if applied {
			service.forgetOperatorSessions(operatorID)
			return nil
		}
	}
	return concurrentChange()
}

func (service *Service) forgetOperatorSessions(operatorID string) {
	service.mu.Lock()
	for hash, session := range service.sessions {
		if session.OperatorID == operatorID {
			delete(service.sessions, hash)
		}
	}
	service.mu.Unlock()
}
