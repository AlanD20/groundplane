package operatorchatauth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/go-webauthn/webauthn/protocol"
	"github.com/go-webauthn/webauthn/webauthn"
)

const maxPasskeyBodyBytes = 64 << 10

type invitationRecord struct {
	User      operator  `json:"operator"`
	ExpiresAt time.Time `json:"expires_at"`
}

type ceremonyRecord struct {
	Invitation string
	ExpiresAt  time.Time
	Passkey    webauthn.SessionData
}

func opaqueTokenHash(secret string) string {
	fingerprint := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(fingerprint[:])
}

func (service *Service) IssueInvite(ctx context.Context, label string, grant Grant) (Invite, error) {
	label = strings.TrimSpace(label)
	if !validLabel(label) || !grant.AllowResources {
		return Invite{}, errs.New(
			errs.KindValidationFailed,
			"An operator name and explicit resource access are required",
		)
	}
	hosts, err := service.grantedHosts(ctx, grant.HostIDs)
	if err != nil {
		return Invite{}, err
	}
	tenants, err := canonicalTenantGrant(grant.TenantIDs)
	if err != nil {
		return Invite{}, err
	}
	invite := Invite{Secret: opaqueToken(), OperatorID: opaqueToken(), ExpiresAt: service.now().Add(inviteLifetime)}
	key := opaqueTokenHash(invite.Secret)
	for range maxCASAttempts {
		records, revision, err := readRecord[map[string]invitationRecord](ctx, service.store, invitesKey)
		if err != nil {
			return Invite{}, err
		}
		if records == nil {
			records = make(map[string]invitationRecord)
		}
		now := service.now()
		for hash, record := range records {
			if !now.Before(record.ExpiresAt) {
				delete(records, hash)
			}
		}
		if len(records) >= maxInvites {
			return Invite{}, errs.New(errs.KindRequestUnavailable, "Too many pending operator invitations")
		}
		records[key] = invitationRecord{
			User: operator{
				ID:             invite.OperatorID,
				Label:          label,
				AllowResources: true,
				CanWrite:       grant.CanWrite,
				Hosts:          hosts,
				TenantIDs:      tenants,
			},
			ExpiresAt: invite.ExpiresAt,
		}
		raw, err := encodeRecord(records)
		if err != nil {
			return Invite{}, err
		}
		applied, err := service.store.Apply(
			ctx,
			map[string]int64{invitesKey: revision},
			map[string][]byte{invitesKey: raw},
		)
		if err != nil {
			return Invite{}, err
		}
		if applied {
			return invite, nil
		}
	}
	return Invite{}, concurrentChange()
}

func (service *Service) BeginRegistration(ctx context.Context, invitation string) (Ceremony, error) {
	if !validToken(invitation) {
		return Ceremony{}, invalidInvitation()
	}
	key := opaqueTokenHash(invitation)
	invitations, _, err := readRecord[map[string]invitationRecord](ctx, service.store, invitesKey)
	if err != nil {
		return Ceremony{}, err
	}
	invite, ok := invitations[key]
	if !ok || !service.now().Before(invite.ExpiresAt) {
		return Ceremony{}, invalidInvitation()
	}
	options, passkey, err := service.passkey.BeginRegistration(
		&invite.User,
		webauthn.WithAuthenticatorSelection(
			protocol.AuthenticatorSelection{UserVerification: protocol.VerificationRequired},
		),
		webauthn.WithResidentKeyRequirement(protocol.ResidentKeyRequirementRequired),
	)
	if err != nil {
		return Ceremony{}, errs.New(errs.KindInternal, "Could not start passkey registration")
	}
	return service.keepCeremony(
		service.enroll,
		key,
		minTime(invite.ExpiresAt, service.now().Add(ceremonyLifetime)),
		options.Response,
		passkey,
	)
}

func (service *Service) BeginLogin(ctx context.Context) (Ceremony, error) {
	if ctx.Err() != nil {
		return Ceremony{}, ctx.Err()
	}
	options, passkey, err := service.passkey.BeginDiscoverableLogin(
		webauthn.WithUserVerification(protocol.VerificationRequired),
	)
	if err != nil {
		return Ceremony{}, errs.New(errs.KindInternal, "Could not start passkey sign-in")
	}
	return service.keepCeremony(service.logins, "", service.now().Add(ceremonyLifetime), options.Response, passkey)
}

func (service *Service) keepCeremony(
	records map[string]ceremonyRecord,
	invitation string,
	expiry time.Time,
	options any,
	passkey *webauthn.SessionData,
) (Ceremony, error) {
	encoded, err := encodeRecord(options)
	if err != nil {
		return Ceremony{}, err
	}
	id := opaqueToken()
	service.mu.Lock()
	defer service.mu.Unlock()
	now := service.now()
	for key, existing := range records {
		if !now.Before(existing.ExpiresAt) || invitation != "" && existing.Invitation == invitation {
			delete(records, key)
		}
	}
	if len(records) >= maxCeremonies {
		return Ceremony{}, errs.New(
			errs.KindRequestUnavailable,
			"Too many pending passkey attempts. Try again shortly.",
		)
	}
	records[id] = ceremonyRecord{Invitation: invitation, ExpiresAt: expiry, Passkey: *passkey}
	return Ceremony{ID: id, Options: json.RawMessage(encoded), ExpiresAt: expiry}, nil
}

func (service *Service) claimCeremony(
	records map[string]ceremonyRecord,
	id string,
	request *http.Request,
) (ceremonyRecord, error) {
	if request == nil || request.Body == nil || !validToken(id) {
		return ceremonyRecord{}, invalidPasskey()
	}
	origins := request.Header.Values("Origin")
	if len(origins) != 1 || origins[0] != service.origin {
		return ceremonyRecord{}, invalidPasskey()
	}
	service.mu.Lock()
	record, ok := records[id]
	delete(records, id)
	service.mu.Unlock()
	if !ok || !service.now().Before(record.ExpiresAt) {
		return ceremonyRecord{}, invalidPasskey()
	}
	return record, nil
}

func (service *Service) FinishRegistration(
	ctx context.Context,
	ceremonyID string,
	request *http.Request,
) (Session, error) {
	ceremony, err := service.claimCeremony(service.enroll, ceremonyID, request)
	if err != nil {
		return Session{}, err
	}
	var credential *webauthn.Credential
	for range maxCASAttempts {
		invitations, revision, err := readRecord[map[string]invitationRecord](ctx, service.store, invitesKey)
		if err != nil {
			return Session{}, err
		}
		invite, ok := invitations[ceremony.Invitation]
		if !ok || !service.now().Before(invite.ExpiresAt) {
			return Session{}, invalidInvitation()
		}
		if credential == nil {
			credential, err = service.passkey.FinishRegistration(
				&invite.User,
				ceremony.Passkey,
				boundedRequest(ctx, request),
			)
			if err != nil {
				return Session{}, invalidPasskey()
			}
		}
		credentialHash := sha256.Sum256(credential.ID)
		credentialKey := "credentials/" + hex.EncodeToString(credentialHash[:])
		if _, used, err := service.store.Get(ctx, credentialKey); err != nil {
			return Session{}, err
		} else if used != 0 {
			return Session{}, invalidPasskey()
		}
		invite.User.Credential = credential
		rawUser, err := encodeRecord(invite.User)
		if err != nil {
			return Session{}, err
		}
		delete(invitations, ceremony.Invitation)
		rawInvites, err := encodeRecord(invitations)
		if err != nil {
			return Session{}, err
		}
		key := operatorKey(invite.User.ID)
		if !service.now().Before(ceremony.ExpiresAt) {
			return Session{}, invalidPasskey()
		}
		applied, err := service.store.Apply(ctx,
			map[string]int64{invitesKey: revision, key: 0, credentialKey: 0},
			map[string][]byte{invitesKey: rawInvites, key: rawUser, credentialKey: []byte(invite.User.ID)},
		)
		if err != nil {
			return Session{}, err
		}
		if applied {
			return service.newSession(invite.User.ID), nil
		}
	}
	return Session{}, concurrentChange()
}

func (service *Service) FinishLogin(ctx context.Context, ceremonyID string, request *http.Request) (Session, error) {
	ceremony, err := service.claimCeremony(service.logins, ceremonyID, request)
	if err != nil {
		return Session{}, err
	}
	parsed, err := protocol.ParseCredentialRequestResponse(boundedRequest(ctx, request))
	if err != nil {
		return Session{}, invalidPasskey()
	}
	for range maxCASAttempts {
		id := string(parsed.Response.UserHandle)
		if !validToken(id) {
			return Session{}, invalidPasskey()
		}
		key := operatorKey(id)
		user, revision, err := readRecord[operator](ctx, service.store, key)
		if err != nil {
			return Session{}, err
		}
		now := service.now()
		if revision == 0 || !user.active(id, now) || user.Credential == nil || !now.Before(ceremony.ExpiresAt) {
			return Session{}, invalidPasskey()
		}
		_, credential, err := service.passkey.ValidatePasskeyLogin(func(_, _ []byte) (webauthn.User, error) {
			return &user, nil
		}, ceremony.Passkey, parsed)
		if err != nil || (credential.Authenticator.CloneWarning && !credential.Flags.BackupEligible) {
			return Session{}, invalidPasskey()
		}
		user.Credential = credential
		raw, err := encodeRecord(user)
		if err != nil {
			return Session{}, err
		}
		applied, err := service.store.Apply(ctx, map[string]int64{key: revision}, map[string][]byte{key: raw})
		if err != nil {
			return Session{}, err
		}
		if applied {
			return service.newSession(user.ID), nil
		}
	}
	return Session{}, concurrentChange()
}

func boundedRequest(ctx context.Context, request *http.Request) *http.Request {
	limited := request.Clone(ctx)
	limited.Body = http.MaxBytesReader(nil, request.Body, maxPasskeyBodyBytes)
	return limited
}

func (user operator) active(id string, now time.Time) bool {
	return user.ID == id && user.AllowResources && !user.Revoked && (user.Credential != nil || user.PIN.active(now))
}

func minTime(first, second time.Time) time.Time {
	if first.Before(second) {
		return first
	}
	return second
}

func invalidInvitation() error {
	return errs.New(errs.KindRequestForbidden, "The operator invitation is invalid, expired, or already used")
}
