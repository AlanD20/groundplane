package agent

import (
	"runtime"
	"time"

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
			ArchitectureVariant:      variant,
			PublicIngressReady:       c.publicIngress != nil,
			RemoteImageReady:         c.remoteImage != nil,
			RemoteGitImageReady:      sessionManagedGitReady(stream),
			PrivateOriginReady:       origin != nil,
			PrivateOriginPeer:        origin,
			OperatorRootDiskReady:    operatorDiskReady,
			OperatorHostCommandReady: operatorCommandReady,
		},
	}})
}

func (c *Client) availableWorkCapacity() int {
	if c.executionWorkers == nil {
		return 0
	}
	return c.executionWorkers.capacity()
}
