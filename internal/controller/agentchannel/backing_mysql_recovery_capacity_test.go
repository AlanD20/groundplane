package agentchannel

import (
	"context"
	"testing"
	"time"

	buildversion "github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type mysqlRecoveryCapacityPeer struct {
	*nativeDispatchPeer
	ordinaryCapacity int32
	first            *agentpb.ControllerMessage
}

func (peer *mysqlRecoveryCapacityPeer) Ready(_ context.Context, _ agentregistration.WorkAuthorization,
	_ workexecution.AgentConcurrency, readiness workdispatch.AgentReadiness,
) ([]workdispatch.Issue, error) {
	// Try two readbacks with only one advertised slot. Ordinary dispatch must
	// receive the remainder and the second recovery must stay off the stream.
	for _, message := range []*agentpb.ControllerMessage{
		peer.first,
		{Payload: &agentpb.ControllerMessage_BackingChangeMysqlStartReadbackDelivery{
			BackingChangeMysqlStartReadbackDelivery: &agentpb.BackingChangeMySQLStartReadbackDelivery{},
		}},
	} {
		err := readiness.SendInterruptedBackingRecovery(message)
		if err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (peer *mysqlRecoveryCapacityPeer) Dispatch(
	_ context.Context,
	_ agentregistration.WorkAuthorization,
	capacity int32,
	_ map[string]string,
	_ func(*agentpb.ControllerMessage) (bool, error),
) ([]workdispatch.Issue, error) {
	peer.ordinaryCapacity = capacity
	return nil, nil
}

func TestMySQLRecoveryConsumesAdvertisedDispatchCapacity(t *testing.T) {
	for name, message := range map[string]*agentpb.ControllerMessage{
		"fence": {Payload: &agentpb.ControllerMessage_BackingChangeMysqlFenceReadbackDelivery{
			BackingChangeMysqlFenceReadbackDelivery: &agentpb.BackingChangeMySQLFenceReadbackDelivery{},
		}},
		"endpoint": {Payload: &agentpb.ControllerMessage_BackingChangeMysqlEndpointReadbackDelivery{
			BackingChangeMysqlEndpointReadbackDelivery: &agentpb.BackingChangeMySQLEndpointReadbackDelivery{},
		}},
		"verify serving": {Payload: &agentpb.ControllerMessage_BackingChangeMysqlVerifyServingReadbackDelivery{
			BackingChangeMysqlVerifyServingReadbackDelivery: &agentpb.BackingChangeMySQLVerifyServingReadbackDelivery{},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			testMySQLRecoveryConsumesAdvertisedDispatchCapacity(t, message)
		})
	}
}

func testMySQLRecoveryConsumesAdvertisedDispatchCapacity(t *testing.T, message *agentpb.ControllerMessage) {
	t.Helper()
	server, session, peer, _ := nativeDispatchFixture(t)
	recovery := &mysqlRecoveryCapacityPeer{nativeDispatchPeer: peer, ordinaryCapacity: -1, first: message}
	server.workDispatch = recovery
	if err := session.RecordReady(time.Now().UTC(), 1, "qa", buildversion.BuildProvenance{}); err != nil {
		t.Fatal(err)
	}
	stream := &nativeDispatchStream{ctx: t.Context()}
	payloads := newAssignmentPayloadDelivery(t.Context(), 2)
	defer payloads.close()
	err := server.dispatchWork(
		stream,
		session,
		1,
		1,
		&agentpb.AgentConfig{MaxConcurrentTasks: 2, MaxParallelOperationsPerTask: 1},
		workdispatch.AgentReadiness{BackingMySQLDirect: true},
		map[string]string{},
		payloads,
	)
	savedCapacity, _ := session.dispatchCapacity()
	if err != nil || len(stream.messages) != 1 || !proto.Equal(stream.messages[0], message) ||
		recovery.ordinaryCapacity != 0 || savedCapacity != 0 {
		t.Fatalf("readback did not share the advertised capacity: sends=%d ordinary=%d saved=%d error=%v",
			len(stream.messages), recovery.ordinaryCapacity, savedCapacity, err)
	}
}
