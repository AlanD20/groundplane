package publicingress

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const moveRestorationKind = "public-ingress-move-restoration"

// MoveRestoration preserves the exact authenticated return to the incumbent.
// The destination may have admitted traffic before restoration, so this record
// alone does not authorize its destruction or release the Move reservation.
type MoveRestoration struct {
	TaskID            string                                  `json:"task_id"`
	Grant             workexecution.MoveCutoverGrant          `json:"grant"`
	AttemptID         string                                  `json:"attempt_id"`
	Direction         workexecution.Direction                 `json:"direction"`
	Evidence          workexecution.Input                     `json:"evidence"`
	Source            ingressexecution.Receipt                `json:"source"`
	PrivateEdge       ingressexecution.PrivateEdgeObservation `json:"private_edge"`
	Process           [16]byte                                `json:"process"`
	Candidate         ingressexecution.Receipt                `json:"candidate"`
	CandidateManifest ingressexecution.PrivateEdgeObservation `json:"candidate_manifest"`
	CandidateRoute    MoveRestorationRoute                    `json:"candidate_route"`
}

type MoveRestorationRoute struct {
	Key       string `json:"key"`
	Host      string `json:"host"`
	Path      string `json:"path"`
	ReleaseID string `json:"release_id"`
}

func MoveRestorationKey(taskID string) string {
	return "/v1/public-ingress/move-restorations/" + taskID
}

// PrepareMoveRestoration must join the edge state restoration and terminal Work
// evidence. Both writes share the same incumbent and pending edge comparison.
func PrepareMoveRestoration(state State, task workexecution.Task, item workexecution.Item,
	attempt workexecution.Attempt, report ingressexecution.Report, evidence workexecution.Input,
) (workqueue.Change, error) {
	grant := task.MoveCutover
	if !matchesMoveRestorationWork(state, task, item) || !state.Move.MatchesSource(state) ||
		state.Pending == nil || state.Pending.TaskID != task.ID || !state.Pending.Authorized ||
		state.Pending.PrivateEdge == nil || state.LastFailedTaskID == task.ID ||
		item.Phase != workexecution.Running || attempt.Number != item.AttemptNumber || attempt.FinishedAt != nil ||
		attempt.Executor.Executor != workexecution.Agent || attempt.TaskID != task.ID ||
		attempt.WorkItemID != item.ID || attempt.ID != item.ActiveAttemptID ||
		attempt.Executor.HostID != state.HostID || attempt.StartedAt == nil || attempt.StartedAt.Before(grant.StartedAt) ||
		attempt.Input != grant.Input ||
		attempt.Direction == workexecution.Forward &&
			(attempt.ID != grant.AttemptID || !attempt.StartedAt.Equal(grant.StartedAt)) ||
		attempt.Direction == workexecution.Recovery && attempt.ID == grant.AttemptID ||
		report.Result != ingressexecution.Restored || report.PrivateEdge == nil {
		return workqueue.Change{}, invalidMoveRestoration()
	}
	plan := state.PendingPlan()
	if err := report.ValidateFor(plan); err != nil {
		return workqueue.Change{}, err
	}
	digest, err := plan.SHA256()
	if err != nil || digest != grant.Input.SHA256 {
		return workqueue.Change{}, invalidMoveRestoration()
	}
	expected, err := ingressexecution.ResultReference(attempt, report)
	if err != nil || expected != evidence {
		return workqueue.Change{}, invalidMoveRestoration()
	}
	candidate := ingressexecution.Receipt{
		RuntimeID: report.Receipt.RuntimeID,
		Digest:    plan.Digest,
		Revision:  plan.Revision,
	}
	manifest := state.Pending.PrivateEdge.Manifest
	observed, err := manifest.Observation()
	if err != nil {
		return workqueue.Change{}, err
	}
	replacement, ok := moveRestorationCandidateOrigin(state, candidate, manifest)
	if !ok {
		return workqueue.Change{}, invalidMoveRestoration()
	}
	value, err := recordcodec.Encode(moveRestorationKind, MoveRestoration{
		TaskID: task.ID, Grant: *grant, AttemptID: attempt.ID, Direction: attempt.Direction, Evidence: evidence,
		Source: *report.Receipt, PrivateEdge: *report.PrivateEdge, Process: state.Move.Process,
		Candidate: candidate, CandidateManifest: observed, CandidateRoute: replacement,
	})
	if err != nil {
		return workqueue.Change{}, err
	}
	key := MoveRestorationKey(task.ID)
	return workqueue.Change{
		Conditions: []keyvalue.Condition{
			{Key: key},
			{Key: Key(state.HostID), ModRevision: state.Revision},
		},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}, nil
}

func moveRestorationCandidateOrigin(state State, candidate ingressexecution.Receipt,
	manifest ingressexecution.PrivateEdgeManifest,
) (MoveRestorationRoute, bool) {
	for _, incumbent := range state.appliedPrivateEdge().Manifest.Publications {
		if incumbent.Capture != state.Move.Source ||
			incumbent.Origin.ReleaseID != state.Move.SourceReleaseID ||
			!incumbent.Origin.Serving {
			continue
		}
		for _, origin := range manifest.Publications {
			if origin.Capture == candidate && origin.RouteKey == incumbent.RouteKey &&
				origin.Origin.Serving &&
				origin.Origin.ReleaseID != state.Move.SourceReleaseID &&
				origin.Origin.Host == incumbent.Origin.Host &&
				origin.Origin.Path == incumbent.Origin.Path {
				return MoveRestorationRoute{
					Key: origin.RouteKey, Host: origin.Origin.Host, Path: origin.Origin.Path, ReleaseID: origin.Origin.ReleaseID,
				}, true
			}
		}
	}
	return MoveRestorationRoute{}, false
}

// ReadMoveRestorationAt binds saved restoration to the still-held edge and the
// exact settled Work result. A changed edge or missing result confers no proof.
func (repository *Repository) ReadMoveRestorationAt(
	ctx context.Context,
	state State,
	task workexecution.Task,
	item workexecution.Item,
	revision int64,
) (keyvalue.Versioned[MoveRestoration], error) {
	var empty keyvalue.Versioned[MoveRestoration]
	if !validMoveRestorationState(state, task, item, revision) {
		return empty, invalidMoveRestoration()
	}
	key := MoveRestorationKey(task.ID)
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision},
	)
	if err != nil {
		return empty, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return empty, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return empty, nil
	}
	proof, err := recordcodec.Decode[MoveRestoration](value.Value, moveRestorationKind)
	if err != nil || value.Key != key || value.ModRevision != state.Revision ||
		!proof.matches(state, task, item) {
		return empty, invalidMoveRestoration()
	}
	return keyvalue.Versioned[MoveRestoration]{
		Record:       proof,
		Revision:     value.ModRevision,
		ReadRevision: revision,
	}, nil
}

func validMoveRestorationState(
	state State,
	task workexecution.Task,
	item workexecution.Item,
	revision int64,
) bool {
	return matchesMoveRestorationWork(state, task, item) && state.Pending == nil &&
		state.LastFailedTaskID == task.ID && state.Move.retainsSource(state) && revision >= state.Revision &&
		item.Phase == workexecution.Settled && item.Outcome == workexecution.Failed
}

func matchesMoveRestorationWork(
	state State,
	task workexecution.Task,
	item workexecution.Item,
) bool {
	grant := task.MoveCutover
	return task.Action == workexecution.ActionMove && task.Stop == nil && grant != nil && state.Move != nil &&
		state.Revision > 0 && state.Move.TaskID == task.ID && state.Move.ServiceID == task.TargetID &&
		state.Move.EnvironmentID == task.Scope.EnvironmentID &&
		grant.EdgeHostID == state.HostID &&
		item.TaskID == task.ID &&
		item.Operation == workexecution.PublicIngress &&
		item.ID == grant.WorkItemID &&
		item.Input != nil &&
		*item.Input == grant.Input &&
		item.TargetID == state.HostID &&
		item.Placement == (workexecution.Placement{Executor: workexecution.Agent, HostID: state.HostID})
}

func (proof MoveRestoration) matches(
	state State,
	task workexecution.Task,
	item workexecution.Item,
) bool {
	if proof.TaskID != task.ID || proof.Grant != *task.MoveCutover ||
		ids.Validate(ids.KindAttempt, proof.AttemptID) != nil || proof.Evidence.Validate() != nil ||
		proof.Source != state.Move.Source || proof.Source != ingressexecution.Receipt(*state.Active) ||
		proof.PrivateEdge != *state.PrivateEdge || proof.Process != state.Move.Process ||
		!proof.Candidate.Valid() || proof.Candidate.RuntimeID != proof.Source.RuntimeID ||
		proof.Candidate.Digest != proof.Source.Digest || proof.Candidate.Revision != state.LastIssued ||
		proof.Candidate.Revision <= proof.Source.Revision || !proof.CandidateManifest.Valid() ||
		proof.CandidateManifest.Generation != state.Move.Manifest.Generation+1 ||
		proof.PrivateEdge != state.Move.Manifest && proof.PrivateEdge != proof.CandidateManifest ||
		ids.Validate(ids.KindDeployment, proof.CandidateRoute.ReleaseID) != nil ||
		proof.CandidateRoute.ReleaseID == state.Move.SourceReleaseID || !proof.CandidateRoute.matchesSource(state) {
		return false
	}
	switch proof.Direction {
	case workexecution.Forward:
		return proof.AttemptID == proof.Grant.AttemptID &&
			item.Cleanup == workexecution.CleanupNone &&
			item.Result != nil &&
			*item.Result == proof.Evidence
	case workexecution.Recovery:
		return proof.AttemptID != proof.Grant.AttemptID &&
			item.Cleanup == workexecution.CleanupComplete &&
			item.CleanupResult != nil &&
			*item.CleanupResult == proof.Evidence
	default:
		return false
	}
}

func (route MoveRestorationRoute) matchesSource(state State) bool {
	for _, publication := range state.appliedPrivateEdge().Manifest.Publications {
		if publication.Capture == state.Move.Source &&
			publication.Origin.ReleaseID == state.Move.SourceReleaseID &&
			publication.Origin.Serving &&
			route.Key == publication.RouteKey &&
			route.Host == publication.Origin.Host &&
			route.Path == publication.Origin.Path {
			return true
		}
	}
	return false
}

func invalidMoveRestoration() error {
	return errs.New(
		errs.KindStateConflict,
		"Move restoration differs from the authorized edge and incumbent",
	)
}
