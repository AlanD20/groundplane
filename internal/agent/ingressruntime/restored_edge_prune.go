package ingressruntime

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type pruneAction func(context.Context, ingressexecution.RestoredPrivateEdgePrune) (ingressexecution.PrivateEdgeObservation, error)

// RunRestoredPrivateEdgePrune never changes Caddy. Reconciliation only
// inspects. Recovery requires a fresh native completion grant to publish.
func (executor *Executor) RunRestoredPrivateEdgePrune(ctx context.Context, attempt workexecution.Attempt,
	plan ingressexecution.RestoredPrivateEdgePrunePlan, exchange Exchange,
) error {
	if executor.remote != nil {
		return errs.New(errs.KindStateConflict, "private edge prune requires the local ingress Agent")
	}
	if err := ingressexecution.ValidateRestoredPrivateEdgePruneAssignment(attempt, plan); err != nil {
		return err
	}
	capture := plan.Capture
	inspect := bindPruneAction(
		executor.host.InspectRestoredPrivateEdgePrune,
		capture,
		attempt.Direction == workexecution.Recovery,
	)
	return executor.run(ctx, attempt, exchange, ingressEffect{
		apply:    bindPruneAction(executor.host.PruneRestoredPrivateEdge, capture, false),
		observe:  inspect,
		recover:  inspect,
		validate: func(report ingressexecution.Report) error { return report.ValidateForRestoredPrivateEdgePrune(plan) },
		validateCompletion: func(grant *agentpb.RestoredPrivateEdgePruneCompletionGrant, current workexecution.Attempt) error {
			return ingressexecution.ValidateRestoredPrivateEdgePruneCompletionGrant(grant, current, plan)
		},
	})
}

func bindPruneAction(
	action pruneAction,
	capture ingressexecution.RestoredPrivateEdgePrune,
	stagedProof bool,
) ingressAction {
	return func(ctx context.Context) (ingressexecution.Report, error) {
		observation, err := action(ctx, capture)
		if err != nil {
			return ingressexecution.Report{}, err
		}
		result := ingressexecution.RestoredPrivateEdgePruned
		if stagedProof && observation == capture.Observed {
			result = ingressexecution.RestoredPrivateEdgeStaged
		}
		return ingressexecution.Report{Result: result,
			Receipt: &capture.Source, PrivateEdge: &observation}, nil
	}
}
