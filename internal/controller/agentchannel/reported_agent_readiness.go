package agentchannel

import (
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func reportedAgentReadiness(ready *agentpb.Ready, remote bool) workdispatch.AgentReadiness {
	return workdispatch.AgentReadiness{
		Staging:                              ready.GetStagingReady(),
		PublicIngress:                        ready.GetPublicIngressReady(),
		BackingChange:                        ready.GetBackingChangeReady(),
		BackingPostgresConnected:             ready.GetBackingPostgresConnectedReady(),
		BackingPostgresLogicalInterruption:   ready.GetBackingPostgresLogicalInterruptionReady(),
		BackingPostgresManaged:               ready.GetBackingPostgresManagedReady(),
		BackingPostgresManagedFenceRecovery:  ready.GetBackingPostgresManagedFenceRecoveryReady(),
		BackingPostgresManagedPrivateCleanup: ready.GetBackingPostgresManagedPrivateCleanupReady(),
		BackingPostgresManagedRollback:       ready.GetBackingPostgresManagedRollbackReady(),
		ManagedPostgresAdoption:              ready.GetManagedPostgresAdoptionReady(),
		BackingPostgresRuntimeChange:         ready.GetBackingPostgresRuntimeChangeReady(),
		BackingPostgresBridgeRetirement:      ready.GetBackingPostgresBridgeRetirementReady(),
		BackingMySQLDirect:                   ready.GetBackingMysqlDirectReady(),
		BackingPostgresStoppedCleanup:        ready.GetBackingPostgresStoppedCleanupReady(),
		BackingPostgresRecoveredAdoption:     ready.GetBackingPostgresRecoveredAdoptionReady(),
		BackingPostgresOriginalRecovery:      ready.GetBackingPostgresOriginalRecoveryReady(),
		RemoteImage:                          ready.GetRemoteImageReady(),
		RemoteGitImage:                       remote && ready.GetRemoteImageReady() && ready.GetRemoteGitImageReady(),
	}
}
