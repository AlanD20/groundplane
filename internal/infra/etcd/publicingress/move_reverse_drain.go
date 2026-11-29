package publicingress

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const moveReverseDrainKind = "public-ingress-move-reverse-drained"

func MoveReverseDrainKey(taskID string) string {
	return "/v1/public-ingress/move-reverse-drains/" + taskID
}

func (proof MoveRestoration) ReverseDrain(
	sourceReleaseID string,
) ingressexecution.RestoredCandidateDrain {
	return ingressexecution.RestoredCandidateDrain{
		Source: proof.Source, Candidate: proof.Candidate, SourceReleaseID: sourceReleaseID,
		CandidateReleaseID: proof.CandidateRoute.ReleaseID, RouteKey: proof.CandidateRoute.Key,
		Host: proof.CandidateRoute.Host, Path: proof.CandidateRoute.Path,
		Process: proof.Process, Manifest: proof.PrivateEdge,
	}
}

// PrepareMoveReverseDrain must follow an authenticated zero observation. The
// exact restored publication, failed edge Work and Task must still be held.
func PrepareMoveReverseDrain(state State, task workqueue.TaskSnapshot, edge workqueue.ItemSnapshot,
	restoration keyvalue.Versioned[MoveRestoration],
) (workqueue.Change, error) {
	if task.Revision <= 0 || edge.Revision <= 0 || restoration.Revision != state.Revision ||
		restoration.ReadRevision < max(task.Revision, edge.Revision, state.Revision) ||
		!validMoveRestorationState(state, task.Task, edge.Item, restoration.ReadRevision) ||
		!restoration.Record.matches(state, task.Task, edge.Item) {
		return workqueue.Change{}, invalidMoveRestoration()
	}
	proof, err := recordcodec.Encode(moveReverseDrainKind, restoration.Record)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := MoveReverseDrainKey(task.Task.ID)
	return workqueue.Change{
		Conditions: []keyvalue.Condition{
			{Key: key}, {Key: MoveRestorationKey(task.Task.ID), ModRevision: restoration.Revision},
			{Key: Key(state.HostID), ModRevision: state.Revision},
			{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
			{Key: workqueue.ItemKey(edge.Item.ID), ModRevision: edge.Revision},
		},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: proof}},
	}, nil
}

// ReadMoveReverseDrainAt proves the zero observation belonged to the current
// held, restored edge and its original failed Work result.
func (repository *Repository) ReadMoveReverseDrainAt(
	ctx context.Context,
	state State,
	task workexecution.Task,
	edge workexecution.Item,
	revision int64,
) (keyvalue.Versioned[MoveRestoration], error) {
	var empty keyvalue.Versioned[MoveRestoration]
	restoration, err := repository.ReadMoveRestorationAt(ctx, state, task, edge, revision)
	if err != nil || restoration.Revision == 0 {
		return empty, err
	}
	key := MoveReverseDrainKey(task.ID)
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
	row := read.Values[0]
	if row == nil {
		return empty, nil
	}
	proof, err := recordcodec.Decode[MoveRestoration](row.Value, moveReverseDrainKind)
	if err != nil || row.Key != key || row.ModRevision <= restoration.Revision ||
		row.ModRevision > revision || proof != restoration.Record {
		return empty, invalidMoveRestoration()
	}
	return keyvalue.Versioned[MoveRestoration]{
		Record:       proof,
		Revision:     row.ModRevision,
		ReadRevision: revision,
	}, nil
}
