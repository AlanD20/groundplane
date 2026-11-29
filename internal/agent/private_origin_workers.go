package agent

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/ingressruntime"
	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (c *Client) ConfigurePrivateOrigin(executor *ingressruntime.PrivateOriginExecutor, peer *agentpb.PrivateOriginPeer,
	expiresAt time.Time,
) error {
	if c == nil || c.remoteHostID == "" || executor == nil || !validPrivateOriginPeer(peer) ||
		!time.Now().Before(expiresAt) {
		return errs.New(
			errs.KindValidationFailed,
			"remote Agent private origin requires a current verified public peer",
		)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.privateOrigin != nil {
		return errs.New(
			errs.KindStateConflict,
			"Agent private origin executor is already configured",
		)
	}
	c.privateOrigin = executor
	c.privateOriginPeer = proto.CloneOf(peer)
	c.privateOriginExpiry = expiresAt
	return nil
}

func validPrivateOriginPeer(peer *agentpb.PrivateOriginPeer) bool {
	if peer == nil || executionplan.RejectUnknown(peer) != nil || !dnsname.Valid(peer.DnsName) ||
		len(peer.Spki) != 32 || [32]byte(peer.Spki) == [32]byte{} {
		return false
	}
	address, err := netip.ParseAddrPort(peer.Address)
	return err == nil && address.String() == peer.Address && address.Addr().Is4() && address.Addr().IsPrivate() &&
		address.Port() == ingressexecution.PrivateRelayPort
}

func (workers *executionWorkers) submitPrivateOrigin(message *agentpb.PrivateOriginAssignment,
	available int, exchange *nativeExchange,
) error {
	if workers.privateOrigin == nil {
		return errs.New(errs.KindStateConflict, "private origin is unavailable on this Agent")
	}
	attempt, plan, err := ingressexecution.DecodePrivateOriginAssignment(message, workers.identity)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return errs.New(errs.KindStateConflict, "private origin execution session is closed")
	}
	if active, exists := workers.active[attempt.WorkItemID]; exists {
		if !proto.Equal(active.privateOrigin, message) {
			return errs.New(
				errs.KindStateConflict,
				"private origin has a different active assignment",
			)
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(attempt.TaskID) {
		return errs.New(errs.KindStateConflict, "Agent execution capacity is exhausted")
	}
	lease, err := workers.ownership.Begin(attempt)
	if err != nil {
		return err
	}
	workers.active[attempt.WorkItemID] = activeExecution{
		attempt:       attempt,
		privateOrigin: proto.CloneOf(message),
	}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		err := workers.privateOrigin.Run(workers.executionContext(attempt), attempt, plan, exchange)
		err = errors.Join(err, lease.Close())
		select {
		case workers.outputs <- executionOutput{attempt: attempt, err: err}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (exchange *nativeExchange) ReportPrivateOrigin(
	ctx context.Context,
	request *agentpb.PrivateOriginResultRequest,
) error {
	_, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_PrivateOriginResultRequest{
			PrivateOriginResultRequest: request,
		}},
		request.GetAttempt(),
		"private_origin_result",
		"",
	)
	return err
}
