package githubapp

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestInstallationCacheSharesMintWithoutCrossingAuthority(t *testing.T) {
	var cache InstallationCache
	var exchanges atomic.Int32
	key := installationCacheKey{
		app: "1", connection: "connection", generation: 2,
		scope: Scope{InstallationID: 3, RepositoryID: 4},
	}
	get := func(key installationCacheKey) (installation, error) {
		return cache.get(t.Context(), key, func() (installation, error) {
			return installation{
				scope: key.scope, expires: time.Now().Add(time.Minute),
				token: fmt.Sprintf("test-token-%d", exchanges.Add(1)),
			}, nil
		})
	}
	var callers sync.WaitGroup
	for range 16 {
		callers.Go(func() {
			access, err := get(key)
			if err != nil || access.token != "test-token-1" {
				t.Errorf("concurrent lookup failed to reuse its scoped token: %v", err)
			}
		})
	}
	callers.Wait()
	if got := exchanges.Load(); got != 1 {
		t.Fatalf("concurrent requests made %d token exchanges, want 1", got)
	}

	rotated := key
	rotated.generation++
	otherRepo := key
	otherRepo.scope.RepositoryID++
	for _, distinct := range []installationCacheKey{rotated, otherRepo} {
		access, err := get(distinct)
		if err != nil || access.token == "test-token-1" {
			t.Fatalf("distinct authority reused the first token: %v", err)
		}
	}
	cache.forget("test-token-1")
	access, err := get(key)
	if err != nil || access.token != "test-token-4" {
		t.Fatalf("invalidated token was reused: %v", err)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := cache.get(cancelled, key, func() (installation, error) {
		t.Fatal("cancelled caller should find the token already cached")
		return installation{}, nil
	}); err != context.Canceled {
		t.Fatalf("cancelled cache lookup returned %v", err)
	}
}
