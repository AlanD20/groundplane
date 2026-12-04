package operatorchat

import (
	"bytes"
	"context"
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchatlink"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestWorkstationPreflightChecksLiveHandoffWithoutConsumingIt(t *testing.T) {
	auth := &testAuthorization{}
	auth.authority.Store(&Authority{OperatorID: "operator", Revision: "current"})
	links := NewSubscriptionLinks(auth, nil, func() string { return "https://console.example.internal" })
	ctx := t.Context()
	start := func() api.OperatorChatLinkStart {
		t.Helper()
		handoff, err := links.Start(ctx, "browser-session")
		if err != nil {
			t.Fatal(err)
		}
		return handoff
	}
	denied := func(err error) {
		t.Helper()
		if kind, ok := errs.KindOf(err); !ok || kind != errs.KindRequestForbidden {
			t.Fatalf("expected handoff to be denied, got %v", err)
		}
	}

	first := start()
	for range 2 {
		if err := links.Check(ctx, first.Code); err != nil {
			t.Fatalf("checking a live handoff failed: %v", err)
		}
	}
	next := start()
	denied(links.Check(ctx, first.Code))

	// An unrelated authenticated operator cannot take over a handoff, even
	// when its exact code was presented by a workstation. No provider exists.
	auth.authority.Store(&Authority{OperatorID: "different-operator", Revision: "current"})
	denied(links.Check(ctx, next.Code))
	_, err := links.Complete(ctx, api.OperatorChatLinkComplete{Code: next.Code})
	denied(err)
	auth.authority.Store(&Authority{OperatorID: "operator", Revision: "current"})
	denied(links.Check(ctx, next.Code))

	expired := start()
	digest := sha256.Sum256([]byte(expired.Code))
	record := links.transfers[digest]
	record.expires = time.Now().Add(-time.Second)
	links.transfers[digest] = record
	denied(links.Check(ctx, expired.Code))
}

func TestSubscriptionCompletePersistsExactOwnerConnectionForInference(t *testing.T) {
	const owner, foreign = "browser-fixture-owner", "browser-fixture-other"
	const model = "fixture-visible-model"
	ctx := t.Context()
	auth := &testAuthorization{}
	auth.authority.Store(&Authority{OperatorID: owner, Revision: "current"})
	credentials, keySet := fixtureSubscriptionCredentials(t)
	var identityReads, modelReads int
	var dropDefault bool
	client := operatorchatlink.NewClient(subscriptionTestDoer(func(request *http.Request) (*http.Response, error) {
		var reply io.Reader
		switch request.URL.String() {
		case credentials.Issuer + "/.well-known/jwks.json":
			identityReads++
			reply = bytes.NewReader(keySet)
		case "https://api.openai.com/v1/models":
			modelReads++
			if request.Header.Get("Authorization") != "Bearer "+credentials.AccessToken {
				t.Fatal("model discovery did not use the transferred plan token")
			}
			catalog := `{"models":[
				{"slug":"fixture-visible-model","display_name":"Fixture model","visibility":"list"},
				{"slug":"fixture-second-model","display_name":"Second model","visibility":"list"},
				{"slug":"fixture-hidden-model","display_name":"Hidden model","visibility":"hidden"}
			]}`
			if dropDefault {
				catalog = strings.Replace(
					catalog,
					`"Fixture model","visibility":"list"`,
					`"Fixture model","visibility":"hidden"`,
					1,
				)
			}
			reply = strings.NewReader(catalog)
		default:
			t.Fatal("subscription contacted an unexpected provider endpoint")
		}
		if request.Method != http.MethodGet {
			t.Fatal("subscription verification made an unexpected provider mutation")
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(reply)}, nil
	}))
	store := subscriptionTestStore{}
	key := sha256.Sum256([]byte("connection encryption for this synthetic test"))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	seal := subscriptionTestCipher{aead}
	connections := NewConnections(store, seal)
	connections.signIn = client
	links := NewSubscriptionLinks(auth, connections, func() string { return "https://console.example.internal" })
	offer, err := links.Start(ctx, "owner-browser-session")
	if err != nil {
		t.Fatal(err)
	}
	input := api.OperatorChatLinkComplete{Code: offer.Code, Model: model, Credentials: credentials}
	saved, err := links.Complete(ctx, input)
	if err != nil || saved.ID == "" || saved.ID != offer.ConnectionID ||
		saved.Provider != operatorchatmodel.ChatGPT || saved.Model != model {
		t.Fatalf("signed handoff did not save its advertised model connection: %v", err)
	}

	raw, revision, err := store.Get(ctx, connectionsKey(owner))
	if err != nil || revision == 0 || !bytes.Contains(raw, []byte(saved.ID)) {
		t.Fatal("the advertised connection was not written to the owner's durable key")
	}
	for _, private := range []string{offer.Code, credentials.AccessToken, credentials.RefreshToken, credentials.IDToken} {
		if bytes.Contains(raw, []byte(private)) {
			t.Fatal("the durable connection record exposed private credential material")
		}
	}
	reopened := NewConnections(store, seal)
	reopened.signIn = client
	listed, err := reopened.List(ctx, owner)
	if err != nil || len(listed) != 1 || listed[0] != saved {
		t.Fatalf("the reopened store did not list the advertised connection: %v", err)
	}
	inference, err := reopened.Inference(ctx, owner, saved.ID)
	if err != nil || inference.Provider != operatorchatmodel.ChatGPT || inference.Model != model ||
		inference.Secret != credentials.AccessToken {
		t.Fatalf("the reopened connection did not provide the selected plan model and token: %v", err)
	}
	other, err := reopened.List(ctx, foreign)
	if err != nil || len(other) != 0 {
		t.Fatal("a different browser could list the owner's connection")
	}
	_, err = reopened.Inference(ctx, foreign, saved.ID)
	if kind, _ := errs.KindOf(err); kind != errs.KindRequestNotFound {
		t.Fatal("a different browser could obtain inference credentials")
	}
	_, err = links.Complete(ctx, input)
	if kind, _ := errs.KindOf(err); kind != errs.KindRequestForbidden || identityReads != 1 || modelReads != 1 {
		t.Fatal("a replay reached token validation or model discovery")
	}
	_, err = reopened.Models(ctx, foreign, saved.ID)
	if kind, _ := errs.KindOf(err); kind != errs.KindRequestNotFound || modelReads != 1 {
		t.Fatal("a different browser could reach the owner's model catalog")
	}
	models, err := reopened.Models(ctx, owner, saved.ID)
	if err != nil || len(models) != 2 || models[1] != (api.OperatorChatModel{
		Slug: "fixture-second-model", DisplayName: "Second model",
	}) {
		t.Fatalf("connection catalog did not expose exactly the visible models: %+v, %v", models, err)
	}
	selected, err := reopened.ResolveModel(ctx, owner, saved.ID, models[1].Slug)
	if err != nil || selected != models[1].Slug {
		t.Fatalf("could not select the second visible model: %q, %v", selected, err)
	}
	_, err = reopened.ResolveModel(ctx, owner, saved.ID, "fixture-hidden-model")
	if kind, _ := errs.KindOf(err); kind != errs.KindMalformedRequest {
		t.Fatalf("a nonvisible model was selectable: %v", err)
	}
	dropDefault = true
	reads := modelReads
	selected, err = reopened.ResolveModel(ctx, owner, saved.ID, "")
	if err != nil || selected != model || modelReads != reads {
		t.Fatalf("omitting the selection did not use the saved default without discovery: %q, %v", selected, err)
	}
	_, err = reopened.ResolveModel(ctx, owner, saved.ID, model)
	if kind, _ := errs.KindOf(err); kind != errs.KindMalformedRequest || modelReads != reads+1 {
		t.Fatalf("explicitly selecting the saved model bypassed catalog validation: %v", err)
	}
}

func fixtureSubscriptionCredentials(t *testing.T) (operatorchatlink.Credentials, []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	credentials := operatorchatlink.Credentials{
		Issuer: "https://auth.openai.com", Subject: "fixture-account", ClientID: "oaiapp_fixture_subscription",
		AccessToken: "fixture-subscription-access", RefreshToken: "fixture-subscription-refresh",
		Scopes: []string{"resource.invoke", "chatgpt.tokens.use.direct"}, ExpiresAt: now.Add(30 * time.Minute),
	}
	encoded := base64.RawURLEncoding
	hash := sha256.Sum256([]byte(credentials.AccessToken))
	claims, err := json.Marshal(map[string]any{
		"iss": credentials.Issuer, "sub": credentials.Subject, "aud": credentials.ClientID,
		"iat": now.Add(-time.Minute).Unix(), "exp": now.Add(time.Hour).Unix(),
		"at_hash": encoded.EncodeToString(hash[:sha256.Size/2]),
	})
	if err != nil {
		t.Fatal(err)
	}
	const keyID = "fixture-subscription-signing"
	header := encoded.EncodeToString([]byte(`{"alg":"RS256","kid":"fixture-subscription-signing"}`))
	protected := header + "." + encoded.EncodeToString(claims)
	digest := sha256.Sum256([]byte(protected))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	credentials.IDToken = protected + "." + encoded.EncodeToString(signature)
	jwks, err := json.Marshal(map[string][]map[string]string{"keys": {{
		"kid": keyID, "kty": "RSA", "alg": "RS256", "use": "sig",
		"n": encoded.EncodeToString(key.N.Bytes()), "e": encoded.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return credentials, jwks
}

type subscriptionTestDoer func(*http.Request) (*http.Response, error)

func (do subscriptionTestDoer) Do(request *http.Request) (*http.Response, error) { return do(request) }

type subscriptionTestCipher struct{ cipher.AEAD }

func (cipher subscriptionTestCipher) Seal(_ context.Context, data []byte) ([]byte, error) {
	return cipher.AEAD.Seal(nil, nil, data, nil), nil
}

func (cipher subscriptionTestCipher) Open(_ context.Context, data []byte) ([]byte, error) {
	return cipher.AEAD.Open(nil, nil, data, nil)
}

type subscriptionTestStore map[string]struct {
	data     []byte
	revision int64
}

func (store subscriptionTestStore) Get(_ context.Context, key string) ([]byte, int64, error) {
	entry := store[key]
	return bytes.Clone(entry.data), entry.revision, nil
}

func (store subscriptionTestStore) Apply(
	_ context.Context,
	checks map[string]int64,
	changes map[string][]byte,
) (bool, error) {
	for key, revision := range checks {
		if store[key].revision != revision {
			return false, nil
		}
	}
	for key, data := range changes {
		entry := store[key]
		entry.data, entry.revision = bytes.Clone(data), entry.revision+1
		store[key] = entry
	}
	return true, nil
}
