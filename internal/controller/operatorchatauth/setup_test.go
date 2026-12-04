package operatorchatauth

import (
	"context"
	"sync"
	"testing"

	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestEnableBindsOnePrivateConsoleAcrossConcurrentRequestsAndRestart(t *testing.T) {
	ctx := context.Background()
	store := &memoryStore{items: make(map[string]memoryItem)}
	hosts := func(context.Context) ([]operatorchat.Host, error) { return nil, nil }
	start := func(override string) *Service {
		t.Helper()
		service, err := New(ctx, override, store, hosts)
		if err != nil {
			t.Fatal(err)
		}
		return service
	}
	first := start("")
	second := start("")
	const tailnet = "https://100.70.0.1:8443"
	const loopback = "https://127.0.0.1:8443"
	if err := first.Enable(ctx, tailnet, loopback); err == nil {
		t.Fatal("enabled chat from a different Console")
	}
	if err := first.Enable(ctx, "https://8.8.8.8", "https://8.8.8.8"); err == nil {
		t.Fatal("enabled chat at a public address")
	}
	if first.Origin() != "" {
		t.Fatal("failed requests persisted an origin")
	}

	var group sync.WaitGroup
	result := make(chan error, 2)
	group.Go(func() { result <- first.Enable(ctx, tailnet, tailnet) })
	group.Go(func() { result <- second.Enable(ctx, loopback, loopback) })
	group.Wait()
	close(result)
	successes := 0
	for err := range result {
		if err == nil {
			successes++
		} else if kind, ok := errs.KindOf(err); !ok || kind != errs.KindStateConflict {
			t.Fatalf("unexpected setup error: %v", err)
		}
	}
	origin := first.Origin()
	if successes != 1 || origin == "" || origin != second.Origin() {
		t.Fatalf("expected one persisted binding, got %d successes at %q and %q", successes, origin, second.Origin())
	}
	restarted := start("")
	if restarted.Origin() != origin {
		t.Fatalf("restarted Controller lost %q", origin)
	}
	if err := restarted.Enable(ctx, origin, origin); err != nil {
		t.Fatalf("same address replay failed: %v", err)
	}
	if override := start(testOrigin).Origin(); override != testOrigin || start("").Origin() != origin {
		t.Fatal("startup override must take precedence without rewriting the saved binding")
	}
}
