package githubapp

import (
	"context"
	"sync"
	"time"
)

const maxCachedInstallations = 64

type installationCacheKey struct {
	app        string
	connection string
	generation uint64
	scope      Scope
}

// InstallationCache holds short-lived repository tokens, never App keys or
// provider job results. Its owner checks the connection before every use.
type InstallationCache struct {
	mu      sync.Mutex
	current map[installationCacheKey]installation
	pending map[installationCacheKey]*installationRefresh
}

type installationRefresh struct {
	done   chan struct{}
	access installation
	err    error
}

func (cache *InstallationCache) get(
	ctx context.Context, key installationCacheKey, load func() (installation, error),
) (installation, error) {
	if err := ctx.Err(); err != nil {
		return installation{}, err
	}
	cache.mu.Lock()
	if access, ok := cache.current[key]; ok && time.Now().Before(access.expires) {
		cache.mu.Unlock()
		return access, nil
	}
	if pending := cache.pending[key]; pending != nil {
		cache.mu.Unlock()
		select {
		case <-ctx.Done():
			return installation{}, ctx.Err()
		case <-pending.done:
			if err := ctx.Err(); err != nil {
				return installation{}, err
			}
			return pending.access, pending.err
		}
	}
	if cache.pending == nil {
		cache.pending = make(map[installationCacheKey]*installationRefresh)
	}
	pending := &installationRefresh{done: make(chan struct{})}
	cache.pending[key] = pending
	cache.mu.Unlock()

	pending.access, pending.err = load()
	cache.mu.Lock()
	if pending.err == nil {
		cache.saveLocked(key, pending.access)
	}
	delete(cache.pending, key)
	close(pending.done)
	cache.mu.Unlock()
	return pending.access, pending.err
}

func (cache *InstallationCache) saveLocked(key installationCacheKey, access installation) {
	now := time.Now()
	for existing, token := range cache.current {
		if !now.Before(token.expires) {
			delete(cache.current, existing)
		}
	}
	if len(cache.current) >= maxCachedInstallations {
		return
	}
	if cache.current == nil {
		cache.current = make(map[installationCacheKey]installation)
	}
	cache.current[key] = access
}

func (cache *InstallationCache) forget(credential string) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for key, access := range cache.current {
		if access.token == credential {
			delete(cache.current, key)
		}
	}
}
