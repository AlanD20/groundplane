package operatorchatauth

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/go-webauthn/webauthn/protocol"
	"github.com/go-webauthn/webauthn/protocol/webauthncbor"
)

const testOrigin = "https://console.example.com"

type memoryItem struct {
	raw      []byte
	revision int64
}

type memoryStore struct {
	mu       sync.Mutex
	revision int64
	items    map[string]memoryItem
}

func (store *memoryStore) Get(_ context.Context, key string) ([]byte, int64, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	item := store.items[key]
	return bytes.Clone(item.raw), item.revision, nil
}

func (store *memoryStore) Apply(_ context.Context, checks map[string]int64, changes map[string][]byte) (bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	for key, expected := range checks {
		if store.items[key].revision != expected {
			return false, nil
		}
	}
	store.revision++
	for key, raw := range changes {
		if raw == nil {
			delete(store.items, key)
		} else {
			store.items[key] = memoryItem{raw: bytes.Clone(raw), revision: store.revision}
		}
	}
	return true, nil
}

func TestPasskeyEnrollmentLoginScopeAndRevocation(t *testing.T) {
	ctx := t.Context()
	store := &memoryStore{items: make(map[string]memoryItem)}
	generation := uint64(1)
	inventory := func(context.Context) ([]operatorchat.Host, error) {
		return []operatorchat.Host{{OperatorChatHost: api.OperatorChatHost{ID: "host"}, Generation: generation}}, nil
	}
	service, err := New(testOrigin, store, inventory)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.IssueInvite(ctx, "Ops", Grant{}); err == nil {
		t.Fatal("invitation issued without explicit resource access")
	}
	tenantID := ids.New(ids.KindTenant)
	invite, err := service.IssueInvite(ctx, "Ops", Grant{
		AllowResources: true, HostIDs: []string{"host"}, TenantIDs: []string{tenantID},
	})
	if err != nil {
		t.Fatal(err)
	}
	creation, err := service.BeginRegistration(ctx, invite.Secret)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	attestation := testAttestation(t, creation, key)
	wrongOrigin := testPasskeyRequest(t, attestation)
	wrongOrigin.Header.Set("Origin", "https://other.example.com")
	if _, err := service.FinishRegistration(ctx, creation.ID, wrongOrigin); err == nil {
		t.Fatal("accepted a credential from a different HTTP origin")
	}
	first, err := service.FinishRegistration(ctx, creation.ID, testPasskeyRequest(t, attestation))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.FinishRegistration(ctx, creation.ID, testPasskeyRequest(t, attestation)); err == nil {
		t.Fatal("registration ceremony replay succeeded")
	}
	if _, err := service.BeginRegistration(ctx, invite.Secret); err == nil {
		t.Fatal("invitation reuse succeeded")
	}
	duplicate, err := service.IssueInvite(ctx, "Other operator", Grant{AllowResources: true})
	if err != nil {
		t.Fatal(err)
	}
	duplicateCeremony, err := service.BeginRegistration(ctx, duplicate.Secret)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.FinishRegistration(ctx, duplicateCeremony.ID, testPasskeyRequest(t, testAttestation(t, duplicateCeremony, key))); err == nil {
		t.Fatal("accepted a credential identifier already bound to another operator")
	}
	original, err := service.Authorize(ctx, first.Credential)
	if err != nil || len(original.Hosts) != 1 || original.CanWrite || original.OperatorID != invite.OperatorID {
		t.Fatalf("unexpected initial authority: %+v, %v", original, err)
	}
	if original.GlobalResources() || original.RequireTenant(tenantID) != nil ||
		original.RequireTenant(ids.New(ids.KindTenant)) == nil || original.RequireTenant("") == nil {
		t.Fatal("passkey enrollment did not preserve the exact named Tenant grant")
	}
	generation++
	changed, err := service.Authorize(ctx, first.Credential)
	if err != nil || len(changed.Hosts) != 0 || changed.Revision == original.Revision {
		t.Fatalf("replacement host stayed authorized: %+v, %v", changed, err)
	}
	login, err := service.BeginLogin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertion := testAssertion(t, login, invite.OperatorID, key)
	second, err := service.FinishLogin(ctx, login.ID, testPasskeyRequest(t, assertion))
	if err != nil || second.OperatorID != invite.OperatorID || second.Credential == first.Credential {
		t.Fatalf("unexpected sign-in: %v", err)
	}
	if _, err := service.FinishLogin(ctx, login.ID, testPasskeyRequest(t, assertion)); err == nil {
		t.Fatal("sign-in ceremony replay succeeded")
	}
	other, err := New(testOrigin, store, inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.RevokeOperator(ctx, invite.OperatorID); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Authorize(ctx, second.Credential); err == nil {
		t.Fatal("revocation did not invalidate a session on the active Controller")
	}
}

func TestSessionIdleAndAbsoluteExpiry(t *testing.T) {
	ctx := t.Context()
	store := &memoryStore{items: make(map[string]memoryItem)}
	service, err := New(testOrigin, store, func(context.Context) ([]operatorchat.Host, error) { return nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	var now = time.Now()
	service.now = func() time.Time { return now }
	id := opaqueToken()
	key := operatorKey(id)
	raw := []byte(`{"id":"` + id + `","allow_resources":true,"credential":{}}`)
	if applied, err := store.Apply(ctx, map[string]int64{key: 0}, map[string][]byte{key: raw}); err != nil || !applied {
		t.Fatalf("could not seed enrolled operator: %v", err)
	}
	idle := service.newSession(id)
	now = now.Add(25 * time.Minute)
	if _, err := service.Authorize(ctx, idle.Credential); err != nil {
		t.Fatal(err)
	}
	now = now.Add(idleLifetime)
	if _, err := service.Authorize(ctx, idle.Credential); err == nil {
		t.Fatal("idle session remained valid at its expiry")
	}
	absolute := service.newSession(id)
	for now = now.Add(15 * time.Minute); now.Before(absolute.ExpiresAt); now = now.Add(15 * time.Minute) {
		if _, err := service.Authorize(ctx, absolute.Credential); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := service.Authorize(ctx, absolute.Credential); err == nil {
		t.Fatal("regular activity extended the absolute expiry")
	}
}

func testPasskeyRequest(t *testing.T, data any) *http.Request {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, testOrigin, bytes.NewReader(raw))
	request.Header.Set("Origin", testOrigin)
	return request
}

func testClientData(t *testing.T, ceremony Ceremony, operation protocol.CeremonyType) []byte {
	t.Helper()
	var options struct {
		Challenge string `json:"challenge"`
	}
	if err := json.Unmarshal(ceremony.Options, &options); err != nil || options.Challenge == "" {
		t.Fatalf("invalid passkey challenge: %v", err)
	}
	raw, err := json.Marshal(
		protocol.CollectedClientData{Type: operation, Challenge: options.Challenge, Origin: testOrigin},
	)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func testCredentialID() protocol.PublicKeyCredential {
	id := []byte("virtual-test-credential")
	return protocol.PublicKeyCredential{
		Credential: protocol.Credential{Type: "public-key", ID: base64.RawURLEncoding.EncodeToString(id)}, RawID: id,
	}
}

func testAuthenticatorData(flags byte, counter uint32) []byte {
	rpID := sha256.Sum256([]byte("console.example.com"))
	payload := append(rpID[:], flags)
	return binary.BigEndian.AppendUint32(payload, counter)
}

func testAttestation(t *testing.T, ceremony Ceremony, private *ecdsa.PrivateKey) protocol.CredentialCreationResponse {
	t.Helper()
	key := struct {
		Kind      int    `cbor:"1,keyasint"`
		Algorithm int    `cbor:"3,keyasint"`
		Curve     int    `cbor:"-1,keyasint"`
		X         []byte `cbor:"-2,keyasint"`
		Y         []byte `cbor:"-3,keyasint"`
	}{2, -7, 1, private.X.FillBytes(make([]byte, 32)), private.Y.FillBytes(make([]byte, 32))}
	keyRaw, err := webauthncbor.Marshal(key)
	if err != nil {
		t.Fatal(err)
	}
	id := testCredentialID()
	authenticator := append(testAuthenticatorData(0x45, 0), make([]byte, 16)...)
	authenticator = binary.BigEndian.AppendUint16(authenticator, uint16(len(id.RawID)))
	authenticator = append(append(authenticator, id.RawID...), keyRaw...)
	attestation, err := webauthncbor.Marshal(struct {
		Format    string            `cbor:"fmt"`
		Statement map[string]string `cbor:"attStmt"`
		Data      []byte            `cbor:"authData"`
	}{"none", map[string]string{}, authenticator})
	if err != nil {
		t.Fatal(err)
	}
	return protocol.CredentialCreationResponse{
		PublicKeyCredential: id,
		AttestationResponse: protocol.AuthenticatorAttestationResponse{
			AuthenticatorResponse: protocol.AuthenticatorResponse{
				ClientDataJSON: testClientData(t, ceremony, protocol.CreateCeremony),
			},
			AttestationObject: attestation,
		},
	}
}

func testAssertion(
	t *testing.T,
	ceremony Ceremony,
	operatorID string,
	private *ecdsa.PrivateKey,
) protocol.CredentialAssertionResponse {
	t.Helper()
	client := testClientData(t, ceremony, protocol.AssertCeremony)
	clientHash := sha256.Sum256(client)
	authenticator := testAuthenticatorData(0x05, 1)
	signed := sha256.Sum256(append(bytes.Clone(authenticator), clientHash[:]...))
	signature, err := ecdsa.SignASN1(rand.Reader, private, signed[:])
	if err != nil {
		t.Fatal(err)
	}
	return protocol.CredentialAssertionResponse{
		PublicKeyCredential: testCredentialID(),
		AssertionResponse: protocol.AuthenticatorAssertionResponse{
			AuthenticatorResponse: protocol.AuthenticatorResponse{ClientDataJSON: client},
			AuthenticatorData:     authenticator, Signature: signature, UserHandle: []byte(operatorID),
		},
	}
}
