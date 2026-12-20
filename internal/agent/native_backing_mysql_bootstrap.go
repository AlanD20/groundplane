package agent

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const mysqlBootstrapDeliveryKind = "backing_change_mysql_bootstrap"

func (exchange *nativeExchange) mySQLCandidateBootstrapSource(
	started workexecution.Attempt,
) MySQLCandidateBootstrapSource {
	return func(ctx context.Context, requested MySQLCandidateBootstrapScope, consume func([]byte) error) error {
		if consume == nil || started.FinishedAt != nil || requested.TaskID != started.TaskID ||
			requested.WorkItemID != started.WorkItemID || requested.AttemptID != started.ID ||
			requested.Executor != started.Executor || !requested.Deadline.Equal(started.Deadline) ||
			!time.Now().Before(started.Deadline) {
			return invalidMySQLBootstrapDelivery()
		}
		scope, err := backingChangeCandidateScope(ctx, started, requested.Effect, requested.GrantRevision)
		if err != nil {
			return err
		}
		hash, err := hex.DecodeString(requested.RuntimeInput.SHA256)
		if err != nil {
			return invalidMySQLBootstrapDelivery()
		}
		request := &agentpb.BackingChangeMySQLBootstrapRequest{Scope: scope,
			RuntimeInput: &agentpb.WorkInputReference{InputId: requested.RuntimeInput.ID, Sha256: hash}}
		_, route, err := executionplan.MySQLBootstrapRoute(request)
		if err != nil {
			return err
		}
		scoped, cancel := context.WithDeadline(ctx, started.Deadline)
		defer cancel()
		stop := context.AfterFunc(exchange.ctx, cancel)
		defer stop()
		response, err := exchange.request(
			scoped,
			&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlBootstrapRequest{
				BackingChangeMysqlBootstrapRequest: request,
			}},
			scope.GetAttempt(),
			mysqlBootstrapDeliveryKind,
			route,
		)
		delivery := response.GetBackingChangeMysqlBootstrapDelivery()
		defer executionplan.ClearMySQLBootstrapDelivery(delivery)
		if err != nil {
			return err
		}
		if !proto.Equal(request, delivery.GetRequest()) ||
			!executionplan.ValidMySQLBootstrapPassword(delivery.GetPassword()) {
			return invalidMySQLBootstrapDelivery()
		}
		if err := scoped.Err(); err != nil {
			return err
		}
		if err := exchange.ctx.Err(); err != nil {
			return err
		}
		if err := consume(delivery.GetPassword()); err != nil {
			return err
		}
		return scoped.Err()
	}
}

func invalidMySQLBootstrapDelivery() error {
	return errs.New(errs.KindStateConflict, "MySQL bootstrap delivery differs from the current candidate grant")
}
