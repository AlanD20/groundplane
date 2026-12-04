package operatorchatauth

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/pkg/api"
)

const testOrigin = "https://console.example.com"

func TestAIChatAcceptsIPOriginsWithinControllerTrustBoundary(t *testing.T) {
	for input, expected := range map[string]string{
		"https://127.0.0.1:55443/": "https://127.0.0.1:55443",
		"https://172.30.246.2:443": "https://172.30.246.2",
		"https://100.70.0.1:8443":  "https://100.70.0.1:8443",
		"https://Console.Internal": "https://console.internal",
	} {
		if origin, err := canonicalHTTPSOrigin(input); err != nil || origin != expected {
			t.Errorf("configured Console address %q resolved to %q, want %q (%v)", input, origin, expected, err)
		}
	}
	for _, input := range []string{
		"http://127.0.0.1:55443", "https://0.0.0.0", "https://8.8.8.8", "https://[::1]",
	} {
		if _, err := canonicalHTTPSOrigin(input); err == nil {
			t.Errorf("accepted unsupported Console address %q", input)
		}
	}
}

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

func TestBrowserIdentityPersistsAndKeepsOwnershipSeparate(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := &memoryStore{items: make(map[string]memoryItem)}
	hosts := []operatorchat.Host{
		{OperatorChatHost: api.OperatorChatHost{ID: "host-b", Name: "Remote Agent", Kind: "agent"}, Generation: 1},
		{OperatorChatHost: api.OperatorChatHost{ID: "controller", Name: "Controller", Kind: "controller"}},
	}
	inventory := func(context.Context) ([]operatorchat.Host, error) { return hosts, nil }
	first := newTestService(t, store, clock, inventory)
	second := newTestService(t, store, clock, inventory)
	type opened struct {
		session Session
		err     error
	}
	start := make(chan struct{})
	results := make(chan opened, 2)
	for _, service := range []*Service{first, second} {
		go func() {
			<-start
			session, err := service.OpenBrowser(ctx)
			results <- opened{session: session, err: err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.session.OperatorID == b.session.OperatorID {
		t.Fatalf("browsers did not obtain separate durable ownership: %v %v", a.err, b.err)
	}
	restarted := newTestService(t, store, clock, inventory)
	for _, session := range []Session{a.session, b.session} {
		authority, err := restarted.Authorize(ctx, session.Credential)
		if err != nil || authority.OperatorID != session.OperatorID || !authority.CanWrite ||
			!authority.GlobalResources() || len(authority.Hosts) != 2 ||
			!session.ExpiresAt.Equal(now.Add(BrowserLifetime)) {
			t.Fatalf("browser ownership or allowed authority changed on restart: %+v %v", authority, err)
		}
		if _, err := first.Authorize(ctx, session.OperatorID); err == nil {
			t.Fatal("the public browser actor ID was accepted as an authorization credential")
		}
		raw, _, err := store.Get(ctx, browsersKey)
		if err != nil || bytes.Contains(raw, []byte(session.Credential)) {
			t.Fatal("the durable store retained a plaintext browser credential")
		}
	}
	before, err := first.Authorize(ctx, a.session.Credential)
	if err != nil {
		t.Fatal(err)
	}
	hosts[0], hosts[1] = hosts[1], hosts[0]
	reordered, err := restarted.Authorize(ctx, a.session.Credential)
	if err != nil || reordered.Revision != before.Revision {
		t.Fatal("Host ordering changed an established scope")
	}
	hosts[1].Generation++
	changed, err := restarted.Authorize(ctx, a.session.Credential)
	if err != nil || changed.Revision == before.Revision {
		t.Fatal("an enrolled Host generation change did not invalidate the previous scope")
	}
	now = now.Add(BrowserLifetime)
	if err := restarted.ValidateBrowser(ctx, a.session.Credential); err == nil {
		t.Fatal("an expired browser credential remained active")
	}
	fresh, err := restarted.OpenBrowser(ctx)
	if err != nil {
		t.Fatal(err)
	}
	entries, _, err := readBrowsers(ctx, store)
	if err != nil || len(entries) != 1 || !entries[fresh.OperatorID].Equal(fresh.ExpiresAt) {
		t.Fatal("opening a new browser did not prune expired entries")
	}
}

func TestCLIChildRevocationAndExpiryDoNotReplaceBrowserOwnership(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	store := &memoryStore{items: make(map[string]memoryItem)}
	service := newTestService(t, store, func() time.Time { return now },
		func(context.Context) ([]operatorchat.Host, error) { return nil, nil })
	browser, err := service.OpenBrowser(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cli, err := service.IssueCLISession(ctx, browser.Credential)
	if err != nil || cli.OperatorID != browser.OperatorID || !cli.ExpiresAt.Equal(now.Add(cliLifetime)) {
		t.Fatalf("invalid CLI session ownership or expiry: %v", err)
	}
	if actor, err := service.Authorize(ctx, cli.Credential); err != nil || actor.OperatorID != browser.OperatorID {
		t.Fatalf("the CLI cannot access its exact browser ownership: %v", err)
	}
	if _, err := service.IssueCLISession(ctx, cli.Credential); err == nil {
		t.Fatal("a CLI child issued another credential")
	}
	if err := service.ValidateBrowser(ctx, cli.Credential); err == nil {
		t.Fatal("a CLI credential was accepted as a browser credential")
	}
	if err := service.RevokeCLISession(ctx, browser.Credential); err != nil {
		t.Fatal(err)
	}
	if err := service.ValidateBrowser(ctx, browser.Credential); err != nil {
		t.Fatal("CLI revocation affected the durable browser session")
	}
	if err := service.RevokeCLISession(ctx, cli.Credential); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Authorize(ctx, cli.Credential); err == nil {
		t.Fatal("a revoked CLI credential remained active")
	}
	now = browser.ExpiresAt.Add(-time.Minute)
	expiring, err := service.IssueCLISession(ctx, browser.Credential)
	if err != nil || !expiring.ExpiresAt.Equal(browser.ExpiresAt) {
		t.Fatalf("a CLI credential outlived its parent browser: %v", err)
	}
	now = browser.ExpiresAt
	if _, err := service.Authorize(ctx, expiring.Credential); err == nil {
		t.Fatal("a CLI credential retained access after browser expiry")
	}
}

func newTestService(t *testing.T, store Store, now func() time.Time, hosts HostInventory) *Service {
	t.Helper()
	service, err := New(context.Background(), testOrigin, store, hosts)
	if err != nil {
		t.Fatal(err)
	}
	service.now = now
	return service
}
