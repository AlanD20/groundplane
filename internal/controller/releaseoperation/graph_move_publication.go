package releaseoperation

import (
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// The generic Work publisher may persist any eight members at a time. These
// members remain inert until the dependency and input barriers are satisfied.
func verifyMovePublicationSuffix(
	request etcd.DirectReleasePreparation,
	task workexecution.Task,
	graph []workexecution.Item,
) error {
	if len(graph) < 3 {
		return errs.New(
			errs.KindStateConflict,
			"Move graph is missing required cutover, cleanup or discard work",
		)
	}
	discard, edge, cleanup := graph[len(graph)-3], graph[len(graph)-2], graph[len(graph)-1]
	if edge.Operation != workexecution.PublicIngress ||
		cleanup.Operation != workexecution.ServiceLifecycle {
		return errs.New(errs.KindStateConflict, "Move graph changed its ingress and cleanup order")
	}
	if err := request.MatchMoveDiscardWork(task, discard); err != nil {
		return err
	}
	if err := request.MatchMoveWork(task, edge); err != nil {
		return err
	}
	if err := request.MatchMoveWork(task, cleanup); err != nil {
		return err
	}
	for _, item := range []workexecution.Item{discard, edge, cleanup} {
		if item.Phase != workexecution.Waiting || item.Wait == nil || item.Wait.Reason != workexecution.WaitInput ||
			item.Input != nil || item.AttemptNumber != 0 ||
			item.ForwardRevoked {
			return errs.New(
				errs.KindStateConflict,
				"Unpublished Move graph contains executable ingress, cleanup or discard work",
			)
		}
	}
	return nil
}
