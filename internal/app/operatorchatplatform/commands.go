package operatorchatplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/infra/docker/operatorhostexec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type RemoteCommands interface {
	OperatorChatCommand(context.Context, string, uint64, operatorhostpolicy.Command) (operatorhostexec.Result, error)
}

func HostCommands(local *operatorhostexec.Executor, remote RemoteCommands) operatorchat.RestrictedHostExecutor {
	return func(ctx context.Context, host operatorchat.Host, command operatorhostpolicy.Command) (operatorhostexec.Result, error) {
		switch {
		case host.Kind == operatorchat.Control && host.ID == operatorchat.LocalControllerID && local != nil:
			return local.Run(ctx, command)
		case host.Kind == "agent" && remote != nil:
			return remote.OperatorChatCommand(ctx, host.ID, host.Generation, command)
		default:
			return operatorhostexec.Result{}, errs.New(
				errs.KindRequestUnavailable,
				"restricted host command target is unavailable",
			)
		}
	}
}
