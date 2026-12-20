package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const mysqlServingRootKind = "backing_change_mysql_serving_root"

func (exchange *nativeExchange) useMySQLCandidateServingRoot(ctx context.Context, started workexecution.Attempt,
	scope MySQLCandidateBootstrapScope, pin *agentpb.BackingInstanceMySQLServingRoot, shutdown [sha256.Size]byte,
	consume func([]byte) error,
) error {
	if consume == nil || started.FinishedAt != nil || scope.TaskID != started.TaskID ||
		scope.WorkItemID != started.WorkItemID || scope.AttemptID != started.ID || scope.Executor != started.Executor ||
		!scope.Deadline.Equal(started.Deadline) {
		return invalidMySQLServingRootDelivery()
	}
	launch, err := backingChangeCandidateScope(ctx, started, scope.Effect, scope.GrantRevision)
	if err != nil {
		return err
	}
	digest, err := hex.DecodeString(scope.RuntimeInput.SHA256)
	if err != nil {
		return invalidMySQLServingRootDelivery()
	}
	request := &agentpb.BackingChangeMySQLServingRootRequest{
		Root:                 proto.CloneOf(pin),
		ShutdownIntentSha256: shutdown[:],
		Scope: &agentpb.BackingChangeMySQLBootstrapRequest{Scope: launch,
			RuntimeInput: &agentpb.WorkInputReference{InputId: scope.RuntimeInput.ID, Sha256: digest}},
	}
	_, key, err := executionplan.MySQLServingRootRoute(request)
	if err != nil {
		return err
	}
	scoped, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	reply, err := exchange.request(
		scoped,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlServingRootRequest{
			BackingChangeMysqlServingRootRequest: request,
		}},
		launch.GetAttempt(),
		mysqlServingRootKind,
		key,
	)
	delivery := reply.GetBackingChangeMysqlServingRootDelivery()
	defer executionplan.ClearMySQLServingRootDelivery(delivery)
	if err != nil {
		return err
	}
	if !proto.Equal(request, delivery.GetRequest()) ||
		!executionplan.ValidMySQLServingRootPassword(delivery.GetPassword()) {
		return invalidMySQLServingRootDelivery()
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

func clearMySQLPrivateDelivery(message *agentpb.ControllerMessage) {
	executionplan.ClearMySQLPrivateAccessAck(message.GetBackingChangeMysqlPrivateAccessAck())
	executionplan.ClearMySQLServingAccessAck(message.GetBackingChangeMysqlServingAccessAck())
	executionplan.ClearMySQLBootstrapDelivery(message.GetBackingChangeMysqlBootstrapDelivery())
	executionplan.ClearMySQLServingRootDelivery(message.GetBackingChangeMysqlServingRootDelivery())
}

func invalidMySQLServingRootDelivery() error {
	return errs.New(errs.KindStateConflict, "MySQL serving root delivery differs from the current reviewed handoff")
}
