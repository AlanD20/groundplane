package remotegitregistry

import (
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/common/remotehost"
)

const (
	probeLifetime      = 30 * time.Second
	maximumProbedHosts = 4096
)

type successfulProbe struct {
	peer      remotehost.Authorization
	expiresAt time.Time
}

// Probes keeps short-lived Docker registry reachability proof for the exact
// authorized enrollment revision of each Host.
type Probes struct {
	mu        sync.Mutex
	hosts     map[string]successfulProbe
	nextSweep time.Time
}

func NewProbes() *Probes {
	return &Probes{}
}

func (probes *Probes) record(peer remotehost.Authorization) {
	if probes == nil || !peer.Identity.Valid() || peer.HostRevision <= 0 {
		return
	}
	probes.mu.Lock()
	defer probes.mu.Unlock()
	now := time.Now()
	if probes.hosts == nil {
		probes.hosts = make(map[string]successfulProbe)
	}
	hostID := peer.Identity.HostID
	current, exists := probes.hosts[hostID]
	if exists && (current.peer.HostRevision > peer.HostRevision ||
		current.peer.HostRevision == peer.HostRevision && current.peer != peer) {
		return
	}
	if !now.Before(probes.nextSweep) {
		for host, proof := range probes.hosts {
			if !now.Before(proof.expiresAt) {
				delete(probes.hosts, host)
			}
		}
		probes.nextSweep = now.Add(probeLifetime)
	}
	if _, exists := probes.hosts[hostID]; !exists && len(probes.hosts) >= maximumProbedHosts {
		return
	}
	probes.hosts[hostID] = successfulProbe{peer: peer, expiresAt: now.Add(probeLifetime)}
}

// Recent requires the caller's current authorization. A replacement Agent or
// a change to the Host enrollment revision requires a fresh Docker probe.
func (probes *Probes) Recent(peer remotehost.Authorization) bool {
	if probes == nil || !peer.Identity.Valid() || peer.HostRevision <= 0 {
		return false
	}
	probes.mu.Lock()
	defer probes.mu.Unlock()
	hostID := peer.Identity.HostID
	proof, found := probes.hosts[hostID]
	if found && !time.Now().Before(proof.expiresAt) {
		delete(probes.hosts, hostID)
		return false
	}
	return found && proof.peer == peer
}
