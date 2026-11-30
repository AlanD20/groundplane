package agent

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"io"
	"sync/atomic"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	managedGitProbeInterval = 15 * time.Second
	managedGitProbeTimeout  = 3 * time.Second
	managedGitProbeLifetime = 25 * time.Second
)

type managedGitProof func(context.Context, tls.Certificate) error

type managedGitSessionConnection interface {
	proveManagedGit(context.Context, managedGitProof) bool
	selectedSessionCertificate() *tls.Certificate
}

type managedGitReadiness interface {
	managedGitReady() bool
}

// ConfigureManagedGitProof connects the opt-in Engine gateway proof to this remote Agent.
func (c *Client) ConfigureManagedGitProof(
	proof func(context.Context, tls.Certificate) error,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.remoteHostID == "" || !c.remoteImage.ManagedGitReady() ||
		c.managedGitProof != nil ||
		proof == nil {
		return errs.New(
			errs.KindStateConflict,
			"managed Git proof requires a provisioned remote Agent before startup",
		)
	}
	c.managedGitProof = proof
	return nil
}

type managedGitStream struct {
	agentStream
	connection managedGitSessionConnection
	lastProof  atomic.Pointer[time.Time]
}

func (c *Client) withManagedGitProof(
	ctx context.Context,
	stream agentStream,
	closer io.Closer,
) agentStream {
	connection, ok := closer.(managedGitSessionConnection)
	if !ok || c.managedGitProof == nil {
		return stream
	}
	managed := &managedGitStream{agentStream: stream, connection: connection}
	go managed.run(ctx, c.managedGitProof)
	return managed
}

func (session *managedGitStream) run(ctx context.Context, proof managedGitProof) {
	ticker := time.NewTicker(managedGitProbeInterval)
	defer ticker.Stop()
	session.refresh(ctx, proof)
	for {
		select {
		case <-ctx.Done():
			session.lastProof.Store(nil)
			return
		case <-ticker.C:
			session.refresh(ctx, proof)
		}
	}
}

func (session *managedGitStream) refresh(ctx context.Context, proof managedGitProof) {
	if !session.connection.proveManagedGit(ctx, proof) {
		session.lastProof.Store(nil)
		return
	}
	passed := time.Now()
	session.lastProof.Store(&passed)
}

func sessionManagedGitReady(stream agentStream) bool {
	session, ok := stream.(managedGitReadiness)
	return ok && session.managedGitReady()
}

func (session *managedGitStream) managedGitReady() bool {
	proof := session.lastProof.Load()
	return proof != nil && time.Since(*proof) < managedGitProbeLifetime &&
		session.connection.selectedSessionCertificate() != nil
}

func (connection *remoteAgentConnection) proveManagedGit(ctx context.Context, proof managedGitProof) bool {
	connection.credentialMu.Lock()
	defer connection.credentialMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, managedGitProbeTimeout)
	defer cancel()
	certificate := connection.selectedSessionCertificate()
	if certificate == nil || ctx.Err() != nil || proof(ctx, *certificate) != nil ||
		ctx.Err() != nil {
		return false
	}
	return connection.selectedSessionCertificate() != nil
}

func (connection *remoteAgentConnection) selectedSessionCertificate() *tls.Certificate {
	certificate, err := connection.renewal.remote.currentCertificate()
	if err != nil || sha256.Sum256(certificate.Certificate[0]) != connection.certificate {
		return nil
	}
	return certificate
}
