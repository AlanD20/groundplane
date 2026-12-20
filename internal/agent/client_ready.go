package agent

import (
	"runtime"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (c *Client) sendReady(stream agentStream) error {
	source := version.Provenance()
	if err := source.Validate(); err != nil {
		return err
	}
	var provenance *agentpb.BuildProvenance
	if source.Known() {
		provenance = &agentpb.BuildProvenance{Kind: source.Kind, Commit: source.Commit}
	}
	stagingReady := c.staging != nil && c.staging.ready && !c.staging.reinspect.Load()
	backingChangeReady := stagingReady && c.executionWorkers != nil && c.executionWorkers.backingChanges != nil
	connectedPostgresReady := backingChangeReady && c.executionWorkers.backingChanges.native != nil &&
		c.executionWorkers.backingChanges.compose != nil
	stoppedPostgresReady := connectedPostgresReady && c.executionWorkers.backingChanges.rollback != nil
	postgresRuntimeChangeReady := stoppedPostgresReady && runtime.GOOS == "linux" && c.images != nil &&
		c.observer != nil &&
		environmentpath.ValidateRoot(c.executionWorkers.backingChanges.volumeRoot) == nil
	managedPostgresReady := stoppedPostgresReady && c.executionWorkers.backingChanges.materializer != nil &&
		environmentpath.ValidateRoot(c.executionWorkers.backingChanges.volumeRoot) == nil
	managedPostgresAdoptionReady := postgresRuntimeChangeReady && managedPostgresReady &&
		c.postgresCatalog.runner != nil
	directMySQLReady := connectedPostgresReady && runtime.GOOS == "linux" &&
		environmentpath.ValidateRoot(c.executionWorkers.backingChanges.volumeRoot) == nil
	capacity := c.availableWorkCapacity()
	variant := ""
	if runtime.GOARCH == "arm64" {
		variant = "v8"
	}
	var origin *agentpb.PrivateOriginPeer
	var operatorDiskReady, operatorCommandReady bool
	if negotiated, ok := stream.(interface{ operatorReadiness() (bool, bool) }); ok {
		operatorDiskReady, operatorCommandReady = negotiated.operatorReadiness()
	}
	if c.remoteHostID != "" && c.privateOrigin != nil && time.Now().Before(c.privateOriginExpiry) {
		origin = proto.CloneOf(c.privateOriginPeer)
	}
	return stream.Send(&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_Ready{
		Ready: &agentpb.Ready{
			Capacity: int32(capacity), Version: version.Value,
			Source:          provenance,
			StagingReady:    &stagingReady,
			OperatingSystem: runtime.GOOS, Architecture: runtime.GOARCH,
			ArchitectureVariant:           variant,
			PublicIngressReady:            c.publicIngress != nil,
			RemoteImageReady:              c.remoteImage != nil,
			RemoteGitImageReady:           sessionManagedGitReady(stream),
			PrivateOriginReady:            origin != nil,
			PrivateOriginPeer:             origin,
			OperatorRootDiskReady:         operatorDiskReady,
			OperatorHostCommandReady:      operatorCommandReady,
			BackingChangeReady:            backingChangeReady,
			BackingPostgresConnectedReady: connectedPostgresReady,
			BackingPostgresLogicalInterruptionReady: stoppedPostgresReady && runtime.GOOS == "linux" &&
				environmentpath.ValidateRoot(c.executionWorkers.backingChanges.volumeRoot) == nil,
			BackingPostgresManagedReady:               managedPostgresReady,
			BackingPostgresManagedRollbackReady:       managedPostgresReady,
			BackingPostgresRuntimeChangeReady:         postgresRuntimeChangeReady,
			ManagedPostgresAdoptionReady:              managedPostgresAdoptionReady,
			BackingPostgresManagedPrivateCleanupReady: managedPostgresReady,
			BackingPostgresManagedFenceRecoveryReady:  managedPostgresReady,
			BackingMysqlDirectReady:                   directMySQLReady,
			BackingPostgresStoppedCleanupReady:        stoppedPostgresReady,
			BackingPostgresBridgeRetirementReady: stoppedPostgresReady &&
				environmentpath.ValidateRoot(c.executionWorkers.backingChanges.volumeRoot) == nil,
			BackingPostgresRecoveredAdoptionReady: stoppedPostgresReady,
			BackingPostgresOriginalRecoveryReady: stoppedPostgresReady &&
				c.executionWorkers.backingChanges.volumeRoot != "",
		},
	}})
}

func (c *Client) availableWorkCapacity() int {
	if c.executionWorkers == nil {
		return 0
	}
	return c.executionWorkers.capacity()
}
