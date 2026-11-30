package remotegitregistry

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	// Docker normally downloads three layers concurrently. The fourth slot
	// leaves room for a config or overlapping retry from the same Engine.
	maximumPeerStreams    = 4
	maximumStreamingPeers = 64
	streamRecheckInterval = time.Second
	streamRecheckTimeout  = time.Second
)

type peerStreams struct {
	mu     sync.Mutex
	active map[[sha256.Size]byte]int
}

func (streams *peerStreams) acquire(peer [sha256.Size]byte) bool {
	streams.mu.Lock()
	defer streams.mu.Unlock()
	count := streams.active[peer]
	if count >= maximumPeerStreams || (count == 0 && len(streams.active) >= maximumStreamingPeers) {
		return false
	}
	if streams.active == nil {
		streams.active = make(map[[sha256.Size]byte]int)
	}
	streams.active[peer] = count + 1
	return true
}

func (streams *peerStreams) release(peer [sha256.Size]byte) {
	streams.mu.Lock()
	defer streams.mu.Unlock()
	if count := streams.active[peer]; count > 1 {
		streams.active[peer] = count - 1
	} else {
		delete(streams.active, peer)
	}
}

func (h *handler) serveBlob(w http.ResponseWriter, r *http.Request, peer tls.ConnectionState,
	resource Resource, grant Grant, selected ByteRange,
) {
	certificate := sha256.Sum256(peer.PeerCertificates[0].Raw)
	if !h.streams.acquire(certificate) {
		http.Error(w, "registry stream limit reached", http.StatusTooManyRequests)
		return
	}
	defer h.streams.release(certificate)

	ctx, cancel := context.WithCancel(r.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.watchBlobAuthority(ctx, cancel, peer, resource, grant)
	}()
	defer func() {
		cancel()
		<-done
	}()
	h.serveContent(w, r.WithContext(ctx), resource, grant, selected)
}

func (h *handler) watchBlobAuthority(ctx context.Context, cancel context.CancelFunc,
	peer tls.ConnectionState, resource Resource, grant Grant,
) {
	ticker := time.NewTicker(streamRecheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checkCtx, finish := context.WithTimeout(ctx, streamRecheckTimeout)
			current, err := h.authorize(checkCtx, peer, resource)
			expired := checkCtx.Err() != nil
			finish()
			if err != nil || expired || current != grant {
				cancel()
				return
			}
		}
	}
}

// Closing the body unblocks an upstream read that did not return immediately
// on context cancellation. The request waits for that Close before releasing
// the stream slot. On normal completion disconnects cannot close it twice.
func closeOnCancellation(ctx context.Context, body io.Closer) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = body.Close()
	})
	return func() {
		if stop() {
			_ = body.Close()
			return
		}
		<-done
	}
}

type streamReader struct {
	ctx  context.Context
	body io.Reader
}

func (reader streamReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := reader.body.Read(buffer)
	if cancelled := reader.ctx.Err(); cancelled != nil {
		return 0, cancelled
	}
	return n, err
}
