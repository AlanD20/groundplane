package workdispatch

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type mySQLServingRecoveryDeliveryFixture struct {
	BackingChangeDeliveryOwner
	readback *agentpb.BackingChangeMySQLServingReadbackDelivery
	fence    *agentpb.BackingChangeMySQLFenceReadbackDelivery
	start    *agentpb.BackingChangeMySQLStartReadbackDelivery
	endpoint *agentpb.BackingChangeMySQLEndpointReadbackDelivery
	verify   *agentpb.BackingChangeMySQLVerifyServingReadbackDelivery
	err      error
}

func (owner mySQLServingRecoveryDeliveryFixture) PrepareInterruptedMySQLServingDelivery(
	context.Context,
	workqueue.ResumeView,
	agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeMySQLServingReadbackDelivery, error) {
	return owner.readback, owner.err
}

func (owner mySQLServingRecoveryDeliveryFixture) PrepareInterruptedMySQLStartDelivery(
	context.Context,
	workqueue.ResumeView,
	agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeMySQLStartReadbackDelivery, error) {
	return owner.start, owner.err
}

func (owner mySQLServingRecoveryDeliveryFixture) PrepareInterruptedMySQLFenceDelivery(
	context.Context,
	workqueue.ResumeView,
	agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeMySQLFenceReadbackDelivery, error) {
	return owner.fence, owner.err
}

func TestMySQLFenceRecoveryDeliversOnlyAPreparedCheckpointThreeReadback(t *testing.T) {
	runtime := []byte{1, 2}
	fence := &agentpb.BackingChangeMySQLFenceReadbackDelivery{
		Assignment: &agentpb.BackingChangeAssignment{RuntimeInput: runtime},
	}
	delivery := AgentDeliveries{backingChange: mySQLServingRecoveryDeliveryFixture{fence: fence}}
	checkpoint := &workexecution.Checkpoint{Sequence: 4}
	view := workqueue.ResumeView{Checkpoint: workqueue.CheckpointSnapshot{Record: checkpoint}}
	sent := 0
	ready := AgentReadiness{
		BackingMySQLDirect: true,
		SendInterruptedBackingRecovery: func(message *agentpb.ControllerMessage) error {
			sent++
			if got := message.GetBackingChangeMysqlFenceReadbackDelivery(); got != fence ||
				!bytes.Equal(got.GetAssignment().GetRuntimeInput(), []byte{1, 2}) {
				t.Fatal("expected prepared fence and its sealed inputs")
			}
			return nil
		},
	}
	handled, err := delivery.sendInterruptedMySQLReadback(
		t.Context(),
		view,
		agentregistration.WorkAuthorization{},
		ready,
	)
	if handled || err != nil || sent != 0 {
		t.Fatal("the fence readback escaped checkpoint 3")
	}
	checkpoint.Sequence = 3
	handled, err = delivery.sendInterruptedMySQLReadback(
		t.Context(),
		view,
		agentregistration.WorkAuthorization{},
		ready,
	)
	if !handled || err != nil || sent != 1 || fence.GetAssignment() != nil || !bytes.Equal(runtime, []byte{0, 0}) {
		t.Fatalf(
			"the exact fence readback did not send or clear its inputs: handled=%v error=%v sends=%d",
			handled,
			err,
			sent,
		)
	}
	delivery.backingChange = mySQLServingRecoveryDeliveryFixture{}
	handled, err = delivery.sendInterruptedMySQLReadback(
		t.Context(),
		view,
		agentregistration.WorkAuthorization{},
		ready,
	)
	if handled || err != nil || sent != 1 {
		t.Fatal("unavailable MySQL recovery consumed the fallback")
	}
}

func (owner mySQLServingRecoveryDeliveryFixture) PrepareInterruptedMySQLEndpointDelivery(
	context.Context,
	workqueue.ResumeView,
	agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeMySQLEndpointReadbackDelivery, error) {
	return owner.endpoint, owner.err
}

func (owner mySQLServingRecoveryDeliveryFixture) PrepareInterruptedMySQLVerifyServingDelivery(
	context.Context,
	workqueue.ResumeView,
	agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeMySQLVerifyServingReadbackDelivery, error) {
	return owner.verify, owner.err
}

func TestMySQLVerifyServingRecoveryChoosesCheckpointTenAndEleven(t *testing.T) {
	for _, sequence := range []uint64{10, 11} {
		runtime := []byte{1, 2}
		verify := &agentpb.BackingChangeMySQLVerifyServingReadbackDelivery{
			Assignment: &agentpb.BackingChangeAssignment{RuntimeInput: runtime},
		}
		delivery := AgentDeliveries{backingChange: mySQLServingRecoveryDeliveryFixture{verify: verify}}
		view := workqueue.ResumeView{
			Checkpoint: workqueue.CheckpointSnapshot{Record: &workexecution.Checkpoint{Sequence: sequence}},
		}
		sent := 0
		ready := AgentReadiness{
			BackingMySQLDirect: true,
			SendInterruptedBackingRecovery: func(message *agentpb.ControllerMessage) error {
				sent++
				if got := message.GetBackingChangeMysqlVerifyServingReadbackDelivery(); got != verify ||
					!bytes.Equal(got.GetAssignment().GetRuntimeInput(), []byte{1, 2}) {
					t.Fatal("expected pending serving verification and its sealed inputs")
				}
				return nil
			},
		}
		handled, err := delivery.sendInterruptedBackingRecovery(
			t.Context(),
			view,
			agentregistration.WorkAuthorization{},
			ready,
		)
		if !handled || err != nil || sent != 1 || verify.GetAssignment() != nil || !bytes.Equal(runtime, []byte{0, 0}) {
			t.Fatalf(
				"checkpoint %d did not deliver the pending serving readback or clear it: handled=%v error=%v sends=%d",
				sequence,
				handled,
				err,
				sent,
			)
		}
	}
}

func TestMySQLEndpointRecoveryChoosesCheckpointEightAndNine(t *testing.T) {
	for _, sequence := range []uint64{8, 9} {
		runtime := []byte{1, 2}
		endpoint := &agentpb.BackingChangeMySQLEndpointReadbackDelivery{
			Assignment: &agentpb.BackingChangeAssignment{RuntimeInput: runtime},
		}
		delivery := AgentDeliveries{backingChange: mySQLServingRecoveryDeliveryFixture{endpoint: endpoint}}
		checkpoint := &workexecution.Checkpoint{Sequence: sequence}
		view := workqueue.ResumeView{Checkpoint: workqueue.CheckpointSnapshot{Record: checkpoint}}
		sent := 0
		ready := AgentReadiness{
			BackingMySQLDirect: true,
			SendInterruptedBackingRecovery: func(message *agentpb.ControllerMessage) error {
				sent++
				if got := message.GetBackingChangeMysqlEndpointReadbackDelivery(); got != endpoint ||
					!bytes.Equal(got.GetAssignment().GetRuntimeInput(), []byte{1, 2}) {
					t.Fatal("expected endpoint recovery and its sealed inputs")
				}
				return nil
			},
		}
		handled, err := delivery.sendInterruptedBackingRecovery(
			t.Context(),
			view,
			agentregistration.WorkAuthorization{},
			ready,
		)
		if !handled || err != nil || sent != 1 || endpoint.GetAssignment() != nil ||
			!bytes.Equal(runtime, []byte{0, 0}) {
			t.Fatalf(
				"checkpoint %d did not deliver the endpoint readback or clear it: handled=%v error=%v sends=%d",
				sequence,
				handled,
				err,
				sent,
			)
		}
	}
}

func TestMySQLStartRecoveryDeliveryUsesThePendingStartCheckpoint(t *testing.T) {
	runtime := []byte{1, 2}
	start := &agentpb.BackingChangeMySQLStartReadbackDelivery{
		Assignment: &agentpb.BackingChangeAssignment{RuntimeInput: runtime},
	}
	serving := &agentpb.BackingChangeMySQLServingReadbackDelivery{}
	delivery := AgentDeliveries{backingChange: mySQLServingRecoveryDeliveryFixture{start: start, readback: serving}}
	checkpoint := &workexecution.Checkpoint{Sequence: 6}
	view := workqueue.ResumeView{Checkpoint: workqueue.CheckpointSnapshot{Record: checkpoint}}
	var received *agentpb.ControllerMessage
	ready := AgentReadiness{
		BackingMySQLDirect: true,
		SendInterruptedBackingRecovery: func(message *agentpb.ControllerMessage) error {
			received = message
			return nil
		},
	}
	handled, err := delivery.sendInterruptedBackingRecovery(
		t.Context(),
		view,
		agentregistration.WorkAuthorization{},
		ready,
	)
	if !handled || err != nil || received.GetBackingChangeMysqlServingReadbackDelivery() != serving ||
		start.GetAssignment() == nil {
		t.Fatalf("the Start recovery escaped checkpoint 7: handled=%v error=%v", handled, err)
	}
	checkpoint.Sequence = 7
	handled, err = delivery.sendInterruptedBackingRecovery(
		t.Context(),
		view,
		agentregistration.WorkAuthorization{},
		ready,
	)
	if !handled || err != nil || received.GetBackingChangeMysqlStartReadbackDelivery() != start ||
		start.GetAssignment() != nil || !bytes.Equal(runtime, []byte{0, 0}) {
		t.Fatalf("pending Start did not receive its read-only delivery and cleanup: handled=%v error=%v", handled, err)
	}
}

func TestMySQLServingRecoveryDeliveryClearsInputsAndStopsOnFailure(t *testing.T) {
	runtime := []byte{1, 2}
	wire := &agentpb.BackingChangeMySQLServingReadbackDelivery{
		Assignment: &agentpb.BackingChangeAssignment{RuntimeInput: runtime},
	}
	transportError := errors.New("replacement stream closed")
	sent := 0
	readiness := AgentReadiness{
		BackingMySQLDirect: true,
		SendInterruptedBackingRecovery: func(message *agentpb.ControllerMessage) error {
			sent++
			delivered := message.GetBackingChangeMysqlServingReadbackDelivery()
			if delivered != wire || !bytes.Equal(delivered.GetAssignment().GetRuntimeInput(), []byte{1, 2}) {
				t.Fatal("expected original sealed inputs on the MySQL recovery message")
			}
			return transportError
		},
	}
	preparationError := errors.New("replacement authority changed")
	delivery := AgentDeliveries{backingChange: mySQLServingRecoveryDeliveryFixture{err: preparationError}}
	handled, err := delivery.sendInterruptedBackingRecovery(
		t.Context(),
		workqueue.ResumeView{},
		agentregistration.WorkAuthorization{},
		readiness,
	)
	if handled || !errors.Is(err, preparationError) || sent != 0 {
		t.Fatalf(
			"preparation failure reached another recovery or the sender: handled=%v error=%v sends=%d",
			handled,
			err,
			sent,
		)
	}
	delivery.backingChange = mySQLServingRecoveryDeliveryFixture{readback: wire}
	handled, err = delivery.sendInterruptedBackingRecovery(
		t.Context(),
		workqueue.ResumeView{},
		agentregistration.WorkAuthorization{},
		readiness,
	)
	if !handled || !errors.Is(err, transportError) || sent != 1 || wire.GetAssignment() != nil ||
		!bytes.Equal(runtime, []byte{0, 0}) {
		t.Fatalf(
			"failed delivery fell through or retained its inputs: handled=%v error=%v sends=%d",
			handled,
			err,
			sent,
		)
	}
}
