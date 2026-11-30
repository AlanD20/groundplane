package ingressexecution

import (
	"crypto/sha256"
	"net/netip"

	"github.com/AlanD20/groundplane/proto/agentpb"
)

// EnvironmentRouterRuntime identifies the acknowledged Component and the
// exact managed configuration expected on its private HTTP listener.
type EnvironmentRouterRuntime struct {
	HostID, ComponentID, ManagedServiceID, PrimaryZoneID string
	Listener                                             netip.AddrPort
	Artifact                                             *agentpb.ComposeArtifact
	RemoteTarget                                         *agentpb.PublicIngressRouterTarget
	ConfigurationSHA256                                  [sha256.Size]byte
}

type EnvironmentRouterWitness struct {
	ContainerID, NetworkID string
	Listener               netip.AddrPort
}
