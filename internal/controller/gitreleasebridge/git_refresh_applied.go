package gitreleasebridge

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func matchesAppliedGitRefresh(
	task workexecution.Task, item workexecution.Item, attempt workexecution.Attempt,
	preparation etcd.DirectReleasePreparation, state storage.State,
) bool {
	refresh := preparation.GitRefresh
	hold := refresh.Reservation
	applied := state.Applied
	if state.HostID != refresh.EdgeHostID || state.Revision <= 0 || state.GitRefresh == nil ||
		!state.GitRefresh.Equal(
			hold,
		) || state.Move != nil || state.Pending != nil || state.Active == nil ||
		state.PrivateEdge == nil || applied == nil || applied.PrivateEdge == nil || !applied.Authorized ||
		applied.TaskID != task.ID || !applied.Matches(*state.Active) || state.LastIssued != state.Active.Revision ||
		attempt.TaskID != task.ID || attempt.WorkItemID != item.ID || attempt.Number != item.AttemptNumber ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.Executor.HostID != state.HostID || attempt.StartedAt == nil || attempt.FinishedAt == nil ||
		attempt.Outcome != workexecution.Succeeded || attempt.Result == nil || item.Input == nil || item.Result == nil ||
		attempt.Input != *item.Input {
		return false
	}
	active := ingressexecution.Receipt(*state.Active)
	update := applied.PrivateEdge
	observed, err := update.Manifest.Observation()
	if err != nil || observed != *state.PrivateEdge || active.Digest != hold.Source.Digest ||
		update.PreviousGeneration != hold.Manifest.Generation || update.PreviousDigest != hold.Manifest.Digest ||
		update.ValidateFor(active, hold.Source) != nil ||
		!gitRefreshRoutesServe(state, hold, active, preparation.Intent.ID, "") {
		return false
	}
	plan := ingressexecution.Plan{
		HostID: state.HostID, TaskID: task.ID, Revision: active.Revision, Digest: active.Digest,
		Addresses: applied.Desired.Addresses, Configuration: applied.Configuration, Predecessor: &hold.Source,
		PrivateEdge: update,
	}
	digest, err := plan.SHA256()
	if err != nil || applied.ReviewToken != digest || *item.Input != (workexecution.Input{
		ID: ids.DeriveAt(ids.KindPlan, task.CreatedAt, task.ID, publicingressoperator.ApplyKind), SHA256: digest,
	}) {
		return false
	}
	report := ingressexecution.Report{
		Result:      ingressexecution.Applied,
		Receipt:     &active,
		PrivateEdge: &observed,
	}
	evidence, err := ingressexecution.ResultReference(attempt, report)
	return err == nil && evidence == *attempt.Result && evidence == *item.Result
}

// The selected routes must all (and only) bind this Release at the new
// receipt, with their retained predecessor and the same enrolled TLS peer.
func gitRefreshRoutesServe(
	state storage.State,
	hold storage.GitRefreshReservation,
	active ingressexecution.Receipt,
	releaseID, proxyDigest string,
) bool {
	manifest := state.Applied.PrivateEdge.Manifest.Publications
	current := make(map[string]ingressexecution.PrivateEdgePublication, len(hold.Routes))
	for _, binding := range manifest {
		if binding.Capture == active && binding.Origin.ReleaseID == releaseID {
			current[binding.RouteKey] = binding
		}
	}
	if len(current) != len(hold.Routes) {
		return false
	}
	for _, route := range hold.Routes {
		before := route.Binding
		after, found := current[before.RouteKey]
		claim := storage.Claim{Hostname: before.Origin.Host, EnvironmentID: hold.EnvironmentID}
		if !found || !slices.Contains(manifest, before) ||
			!slices.Contains(state.Applied.Desired.RouteIDs, route.RouteID) ||
			!slices.Contains(state.Applied.Claims, claim) ||
			!after.Origin.Serving ||
			after.Origin.Host != before.Origin.Host ||
			after.Origin.Path != before.Origin.Path ||
			after.Origin.Workload.Port() != before.Origin.Workload.Port() ||
			proxyDigest != "" && after.Origin.ProxyDigest != proxyDigest ||
			after.Endpoint != before.Endpoint ||
			after.OriginName != before.OriginName ||
			after.OriginSPKI != before.OriginSPKI {
			return false
		}
	}
	return true
}
