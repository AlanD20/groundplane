package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/ingressruntime"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/pkg/errs"
	"google.golang.org/protobuf/proto"
)

// PublicIngressEnrollment returns the Agent's authenticated remote identity.
// The local Unix socket has no remote enrollment.
func (c *Client) PublicIngressEnrollment() remotehost.Identity {
	return c.remoteEnrollment
}

func (c *Client) ConfigureRemotePublicIngressExecutor(
	journal *agentworkjournal.Journal,
	host ingressruntime.RemoteHost,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	observer := c.ingressObservation
	if c.started || c.publicIngress != nil || observer == nil || c.remoteEnrollment != observer.identity ||
		c.processGeneration == [16]byte{} {
		return errs.New(errs.KindStateConflict, "remote public ingress executor requires the installed Host approval")
	}
	process := c.processGeneration
	executor, err := ingressruntime.NewRemoteExecutor(journal, host, func(
		ctx context.Context, attempt workexecution.Attempt, authority *ingressexecution.RemoteAuthority,
	) error {
		return observer.verifyForward(ctx, attempt, process, authority)
	})
	if err != nil {
		return err
	}
	c.publicIngress = executor
	return nil
}

func (observer ingressObservation) verifyForward(ctx context.Context, attempt workexecution.Attempt, process [16]byte,
	authority *ingressexecution.RemoteAuthority,
) error {
	if authority == nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Generation != authority.ExecutorGeneration ||
		attempt.Executor.HostID != observer.identity.HostID ||
		attempt.Executor.AgentID != observer.identity.AgentID ||
		process != authority.ProcessGeneration {
		return errs.New(errs.KindStateConflict, "remote ingress Forward is bound to a different Agent process")
	}
	query, expected, err := authority.Open()
	if err != nil {
		return err
	}
	actual, err := observer.observe(ctx, query)
	if err != nil {
		return err
	}
	if !proto.Equal(actual, expected) {
		return errs.New(errs.KindStateConflict, "remote ingress Host evidence changed after publication review")
	}
	return nil
}
