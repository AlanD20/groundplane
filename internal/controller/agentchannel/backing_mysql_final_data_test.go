package agentchannel

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type mysqlFinalDataRouteOwner struct {
	BackingChangeGrantOwner
	reads, reports int
}

func (owner *mysqlFinalDataRouteOwner) MySQLFinalData(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLFinalDataScope,
) (*agentpb.BackingChangeMySQLFinalDataDelivery, error) {
	if _, err := authorization.Conditions(); err != nil {
		return nil, err
	}
	owner.reads++
	return &agentpb.BackingChangeMySQLFinalDataDelivery{Scope: request}, nil
}

func (owner *mysqlFinalDataRouteOwner) MySQLFinalDataReport(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeMySQLFinalDataReport,
) (*agentpb.BackingChangeMySQLFinalDataAck, error) {
	if _, err := authorization.Conditions(); err != nil {
		return nil, err
	}
	owner.reports++
	return &agentpb.BackingChangeMySQLFinalDataAck{Scope: report.GetScope()}, nil
}

func TestMySQLFinalDataChannelRejectsAnotherHostBeforeRouting(t *testing.T) {
	server, session, peer, _ := nativeDispatchFixture(t)
	owner := &mysqlFinalDataRouteOwner{}
	server.backingChangeGrants = owner
	foreign := proto.CloneOf(peer.attempt)
	foreign.HostId = ids.New(ids.KindHost)
	for _, read := range []bool{true, false} {
		input := func(attempt *agentpb.WorkAttemptIdentity) *agentpb.AgentMessage {
			scope := &agentpb.BackingChangeMySQLFinalDataScope{
				Attempt:       attempt,
				GrantRevision: 42,
				EffectSha256:  make([]byte, 32),
			}
			if read {
				return &agentpb.AgentMessage{
					Payload: &agentpb.AgentMessage_BackingChangeMysqlFinalDataRequest{
						BackingChangeMysqlFinalDataRequest: scope,
					},
				}
			}
			return &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlFinalDataReport{
				BackingChangeMysqlFinalDataReport: &agentpb.BackingChangeMySQLFinalDataReport{Scope: scope},
			}}
		}
		before := owner.reads + owner.reports
		handled, reply, err := server.nativeOperationReport(session, 1, input(foreign))
		if !handled || err == nil || reply != nil || owner.reads+owner.reports != before {
			t.Fatalf("foreign MySQL attempt reached a final-data owner: handled=%v error=%v", handled, err)
		}
		handled, reply, err = server.nativeOperationReport(session, 1, input(peer.attempt))
		if !handled || err != nil || owner.reads+owner.reports != before+1 ||
			read &&
				reply.GetBackingChangeMysqlFinalDataDelivery() == nil || !read && reply.GetBackingChangeMysqlFinalDataAck() == nil {
			t.Fatalf("authenticated MySQL report did not reach its typed owner: handled=%v error=%v", handled, err)
		}
	}
}
