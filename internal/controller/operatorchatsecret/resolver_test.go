package operatorchatsecret

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/secrets"
)

func TestResolveIsMetadataOnlyAndUseRequiresTheCurrentTenantGrant(t *testing.T) {
	fixture := newSecretFixture(t)
	ctx := t.Context()
	if _, err := fixture.resolver.Resolve(ctx, Scope{}, fixture.secretID); err == nil {
		t.Fatal("empty scope resolved a project Secret")
	}
	if _, err := fixture.resolver.Resolve(ctx, fixture.scope, fixture.platformID); err == nil {
		t.Fatal("Tenant scope resolved a Platform Secret")
	}
	if _, err := fixture.resolver.Resolve(ctx, Scope{AllTenants: true}, fixture.platformID); err == nil {
		t.Fatal("global Tenant access implied a Platform Secret grant")
	}
	platformGrant := Scope{AllTenants: true, AllowPlatform: true}
	if ref, err := fixture.resolver.Resolve(ctx, platformGrant, fixture.platformID); err != nil ||
		ref.Metadata().Scope != core.SecretScopePlatform {
		t.Fatalf("explicit Platform scope did not resolve metadata: %v", err)
	}
	if _, err := fixture.resolver.Resolve(ctx, fixture.scope, "SERVICE_TOKEN"); err == nil {
		t.Fatal("named Secret capture accepted a key instead of a stable ID")
	}
	reference, err := fixture.resolver.Resolve(ctx, fixture.scope, fixture.secretID)
	if err != nil {
		t.Fatal(err)
	}
	metadata := reference.Metadata()
	if metadata.ID != fixture.secretID || metadata.ProjectID != fixture.projectID ||
		metadata.TenantID != fixture.scope.TenantIDs[0] || metadata.Key != "SERVICE_TOKEN" {
		t.Fatalf("wrong Secret metadata: %+v", metadata)
	}
	for _, read := range fixture.store.requests {
		if slices.Contains(read.Keys, secrets.ValueKey(fixture.secretID)) ||
			slices.Contains(read.Keys, secrets.ValueKey(fixture.platformID)) {
			t.Fatal("metadata resolution requested raw value bytes")
		}
	}
	before := len(fixture.store.requests)
	other := Scope{TenantIDs: []string{ids.New(ids.KindTenant)}}
	if err := fixture.resolver.Use(ctx, other, reference, func([]byte) error {
		t.Error("cross-Tenant use reached the consumer")
		return nil
	}); err == nil || fixture.cipher.opens != 0 || len(fixture.store.requests) != before {
		t.Fatal("a stale Tenant grant was allowed to read or open the Secret")
	}
	var consumed []byte
	if err := fixture.resolver.Use(ctx, fixture.scope, reference, func(value []byte) error {
		if !bytes.Equal(value, []byte(secretCanary)) {
			t.Fatal("typed consumer did not get the approved bytes")
		}
		consumed = value
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if fixture.cipher.opens != 1 || !cleared(consumed) || !cleared(fixture.store.lastValueBytes) {
		t.Fatal("the typed consumer or read snapshot retained secret bytes")
	}
}

func TestUseFencesConcurrentChangesBeforeOpeningSecret(t *testing.T) {
	for _, changed := range []string{"rotation", "value only", "project", "tenant", "deletion fence"} {
		t.Run(changed, func(t *testing.T) {
			fixture := newSecretFixture(t)
			ctx := t.Context()
			reference, err := fixture.resolver.Resolve(ctx, fixture.scope, fixture.secretID)
			if err != nil {
				t.Fatal(err)
			}
			fixture.store.beforeValueRead = func() {
				fixture.store.revision++
				switch changed {
				case "rotation":
					fixture.store.changeRevision(secrets.RecordKey(fixture.secretID))
					fixture.store.changeRevision(secrets.ValueKey(fixture.secretID))
				case "value only":
					fixture.store.changeRevision(secrets.ValueKey(fixture.secretID))
				case "project":
					fixture.store.changeRevision(hierarchy.ProjectKey(fixture.projectID))
				case "tenant":
					fixture.store.changeRevision(hierarchy.TenantKey(fixture.scope.TenantIDs[0]))
				case "deletion fence":
					fixture.store.add(secretFence(fixture.secretID), []byte("deletion-fenced"))
				}
			}
			err = fixture.resolver.Use(ctx, fixture.scope, reference, func([]byte) error {
				t.Error("stale consent reached the typed consumer")
				return nil
			})
			if err == nil || fixture.cipher.opens != 0 || !cleared(fixture.store.lastValueBytes) {
				t.Fatal("a stale Secret revision was opened or retained")
			}
		})
	}
}

const secretCanary = "synthetic-private-canary"

type secretFixture struct {
	resolver                        *Resolver
	store                           *syntheticSecretStore
	cipher                          *fixtureCipher
	scope                           Scope
	secretID, platformID, projectID string
}

func newSecretFixture(t *testing.T) secretFixture {
	t.Helper()
	store := &syntheticSecretStore{revision: 8, entries: map[string]*keyvalue.KeyValue{}}
	cipher := &fixtureCipher{}
	protector, err := secretvalue.NewProtector(cipher, cipher)
	if err != nil {
		t.Fatal(err)
	}
	resolver, err := New(store, protector)
	if err != nil {
		t.Fatal(err)
	}
	tenantID, projectID := ids.New(ids.KindTenant), ids.New(ids.KindProject)
	secretID, platformID := ids.New(ids.KindSecret), ids.New(ids.KindSecret)
	tenant, err := hierarchy.EncodeTenant(hierarchy.TenantRecord{ID: tenantID, Slug: "test", Name: "Test"})
	if err != nil {
		t.Fatal(err)
	}
	project, err := hierarchy.EncodeProject(hierarchy.ProjectRecord{
		ID: projectID, TenantID: tenantID, Kind: hierarchy.ProjectKindTenant, Slug: "test", Name: "Test",
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	projectSecret, err := secrets.NewProjectRecord(secretID, projectID, "SERVICE_TOKEN", core.SecretKindEnvVar, "", now)
	if err != nil {
		t.Fatal(err)
	}
	platformSecret, err := secrets.NewPlatformRecord(platformID, "SERVICE_TOKEN", core.SecretKindEnvVar, "", now)
	if err != nil {
		t.Fatal(err)
	}
	store.add(hierarchy.TenantKey(tenantID), tenant)
	store.add(hierarchy.ProjectKey(projectID), project)
	for _, record := range []secrets.Record{projectSecret, platformSecret} {
		encoded, err := secrets.EncodeRecord(record)
		if err != nil {
			t.Fatal(err)
		}
		envelope, err := protector.Seal(t.Context(), []byte(secretCanary))
		if err != nil {
			t.Fatal(err)
		}
		info := envelope.Metadata()
		value, err := secrets.EncodeStoredValue(secrets.StoredValue{
			SecretID: record.Secret.ID, EnvelopeVersion: uint8(info.Version), Cipher: string(info.Cipher),
			DigestAlgorithm: string(info.Digest.Algorithm), CiphertextSHA256: info.Digest.Value,
			Ciphertext: envelope.Ciphertext(),
		})
		envelope.Clear()
		if err != nil {
			t.Fatal(err)
		}
		store.add(secrets.RecordKey(record.Secret.ID), encoded)
		store.add(secrets.ValueKey(record.Secret.ID), value)
	}
	return secretFixture{
		resolver: resolver, store: store, cipher: cipher, scope: Scope{TenantIDs: []string{tenantID}},
		secretID: secretID, platformID: platformID, projectID: projectID,
	}
}

type fixtureCipher struct{ opens int }

func (fixtureCipher) Seal(_ context.Context, value []byte) ([]byte, error) {
	return append([]byte("synthetic-cipher:"), value...), nil
}

func (cipher *fixtureCipher) Open(_ context.Context, value []byte) ([]byte, error) {
	cipher.opens++
	plain, ok := bytes.CutPrefix(value, []byte("synthetic-cipher:"))
	if !ok {
		return nil, errors.New("invalid synthetic envelope")
	}
	return bytes.Clone(plain), nil
}

type syntheticSecretStore struct {
	revision        int64
	entries         map[string]*keyvalue.KeyValue
	requests        []keyvalue.GetManyRequest
	lastValueBytes  []byte
	beforeValueRead func()
}

func (store *syntheticSecretStore) add(key string, data []byte) {
	store.entries[key] = &keyvalue.KeyValue{Key: key, ModRevision: store.revision, Version: 1, Value: data}
}

func (store *syntheticSecretStore) changeRevision(key string) {
	store.entries[key].ModRevision = store.revision
}

func (store *syntheticSecretStore) GetMany(
	_ context.Context, request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	store.requests = append(store.requests, request)
	if len(request.Keys) >= 3 && store.beforeValueRead != nil {
		store.beforeValueRead()
		store.beforeValueRead = nil
	}
	// This fixture has no historical revisions. Resolve's follow-up reads
	// must use the current fixed snapshot, while Use must request a new one.
	if request.Revision != 0 && request.Revision != store.revision {
		return nil, errors.New("wrong synthetic revision")
	}
	result := &keyvalue.GetManyResult{
		ReadRevision: store.revision, ResponseRevision: store.revision,
		Values: make([]*keyvalue.KeyValue, len(request.Keys)),
	}
	for index, key := range request.Keys {
		if stored := store.entries[key]; stored != nil {
			owned := *stored
			owned.Value = bytes.Clone(stored.Value)
			result.Values[index] = &owned
		}
	}
	if len(request.Keys) >= 3 && result.Values[1] != nil {
		store.lastValueBytes = result.Values[1].Value
	}
	return result, nil
}

func cleared(value []byte) bool {
	return len(value) > 0 && !slices.ContainsFunc(value, func(b byte) bool { return b != 0 })
}
