package agentworkjournal

import (
	"bytes"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// TerminalDelivery retains one exact outbound result and its authenticated
// acknowledgement. It is transport evidence, never permission to execute.
// Secret/configuration/hook delivery messages cannot enter this closed boundary.
type TerminalDelivery struct {
	Request []byte `json:"request"`
	Reply   []byte `json:"reply,omitempty"`
}

// Only Managed PostgreSQL provisioning may use the larger request allowance.
// The operation and acknowledgement have their existing bounds, plus JSON base64.
const (
	maximumOrdinaryAttemptRecordBytes = MaximumRecordBytes + 2*((workreceipt.MaximumBytes+2)/3*4) + 256
	MaximumAttemptRecordBytes         = MaximumRecordBytes + ((backingprovision.ManagedPostgresCompletionEnvelopeBytes + 2) / 3 * 4) + ((workreceipt.MaximumBytes + 2) / 3 * 4) + 256
)

func (delivery TerminalDelivery) Message() (*agentpb.AgentMessage, error) {
	if len(delivery.Request) == 0 || len(delivery.Request) > backingprovision.ManagedPostgresCompletionEnvelopeBytes {
		return nil, invalid()
	}
	request := new(agentpb.AgentMessage)
	if err := proto.Unmarshal(delivery.Request, request); err != nil {
		return nil, invalid()
	}
	if len(delivery.Request) > workreceipt.TerminalRequestLimit(request) {
		return nil, invalid()
	}
	if _, _, supported, err := workreceipt.Describe(request); err != nil || !supported {
		return nil, invalid()
	}
	return request, nil
}

func (delivery TerminalDelivery) Acknowledgement() (*agentpb.ControllerMessage, error) {
	if len(delivery.Reply) == 0 {
		return nil, nil
	}
	if len(delivery.Reply) > workreceipt.MaximumBytes {
		return nil, invalid()
	}
	request, err := delivery.Message()
	if err != nil {
		return nil, err
	}
	reply := new(agentpb.ControllerMessage)
	if err := proto.Unmarshal(delivery.Reply, reply); err != nil || workreceipt.Match(request, reply) != nil {
		return nil, invalid()
	}
	return reply, nil
}

const backingChangeCompletion = "backing_change_completion"

func (delivery TerminalDelivery) validate(
	attempt workexecution.Attempt,
	backingChangePostgres, managedPostgresProvision *standaloneRecord,
) error {
	request, err := delivery.Message()
	if err != nil {
		return err
	}
	identity, kind, _, err := workreceipt.Describe(request)
	if err != nil {
		return err
	}
	managed := request.GetBackingProvisionCompletionRequest().GetManagedPostgres() != nil
	if managedPostgresProvision != nil {
		managed = managed && attempt.Direction == workexecution.Forward ||
			kind == "backing_failure" && attempt.Direction == workexecution.Forward ||
			kind == "backing_recovery" && attempt.Direction == workexecution.Recovery
	}
	if (kind == backingChangeCompletion) != (backingChangePostgres != nil) ||
		managed != (managedPostgresProvision != nil) {
		return invalid()
	}
	claimed, err := workexecution.DecodeAgentAttempt(identity, attempt.Executor)
	if err != nil || !workexecution.SameAssignment(claimed, attempt) {
		return invalid()
	}
	reply, err := delivery.Acknowledgement()
	if err != nil {
		return err
	}
	backing := backingChangePostgres
	if managed {
		backing = managedPostgresProvision
	}
	if backing != nil {
		if reply == nil {
			if backing.Receipt != nil {
				return invalid()
			}
			return nil
		}
		terminal, _, err := workreceipt.Terminal(request, reply, attempt)
		if err != nil {
			return err
		}
		if backing.Receipt != nil && !sameBackingReceipt(backing.Receipt, terminal) {
			return invalid()
		}
	}
	return nil
}

func sameTerminalRequest(delivery TerminalDelivery, request *agentpb.AgentMessage) bool {
	previous, err := delivery.Message()
	return err == nil && proto.Equal(previous, request)
}

func sameTerminalReply(delivery TerminalDelivery, reply []byte) bool {
	return bytes.Equal(delivery.Reply, reply)
}
