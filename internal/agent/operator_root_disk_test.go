package agent

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorrootdisk"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/metadata"
)

func TestOperatorRootDiskRequiresCurrentRemoteEnrollmentAndNegotiation(t *testing.T) {
	t.Setenv(agentprotocol.AgentImageEnv, "example.test/agent@sha256:"+strings.Repeat("a", 64))
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 7}
	c := &Client{remoteEnrollment: identity}
	if session := c.openOperatorDisk(t.Context(), ingressHeaderStream{}); session != nil {
		session.close()
		t.Fatal("legacy stream enabled the root disk diagnostic")
	}
	stream := ingressHeaderStream{
		headers: metadata.Pairs(operatorrootdisk.Header, operatorrootdisk.Version),
	}
	session := c.openOperatorDisk(t.Context(), stream)
	if session == nil {
		t.Fatal("capable authenticated remote Agent did not enable root disk diagnostics")
	}
	defer session.close()
	native := newNativeExchange(t.Context(), nil)
	defer native.close()
	err := c.handleOperatorRootDisk(session, native, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_OperatorRootDiskRequest{
			OperatorRootDiskRequest: &agentpb.OperatorRootDiskRequest{
				RequestId: ids.NewULID(), HostId: identity.HostID, AgentId: identity.AgentID,
				EnrollmentGeneration: identity.Generation - 1,
			},
		},
	})
	if err == nil || len(session.active) != 0 || len(native.outgoing) != 0 {
		t.Fatal("Agent executed an obsolete enrollment's filesystem request")
	}
}
