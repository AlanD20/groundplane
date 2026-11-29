package publicingress

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const moveDrainKind = "public-ingress-move-drained"

// MoveDrain seals a zero-admission observation of the old Release on the same
// edge process that was serving it before the Move.
type MoveDrain struct {
	TaskID      string                                  `json:"task_id"`
	Source      ingressexecution.Receipt                `json:"source"`
	Replacement ingressexecution.Receipt                `json:"replacement"`
	ReleaseID   string                                  `json:"release_id"`
	RouteKey    string                                  `json:"route_key"`
	Process     [16]byte                                `json:"process"`
	Manifest    ingressexecution.PrivateEdgeObservation `json:"manifest"`
}

func MoveDrainKey(taskID string) string { return "/v1/public-ingress/move-drains/" + taskID }

func (state State) MoveDrainTarget() (MoveDrain, ingressexecution.PrivateEdgePublication, bool) {
	var empty MoveDrain
	var noRoute ingressexecution.PrivateEdgePublication
	move := state.Move
	if move == nil || state.Revision <= 0 || state.Pending != nil || !move.retainsSource(state) ||
		state.Applied.TaskID != move.TaskID || ingressexecution.Receipt(*state.Active) == move.Source {
		return empty, noRoute, false
	}
	manifest := state.Applied.PrivateEdge.Manifest
	observed, err := manifest.Observation()
	if err != nil || observed != *state.PrivateEdge {
		return empty, noRoute, false
	}
	active := ingressexecution.Receipt(*state.Active)
	for _, incumbent := range manifest.Publications {
		if incumbent.Capture != move.Source || !incumbent.Origin.Serving ||
			incumbent.Origin.ReleaseID != move.SourceReleaseID {
			continue
		}
		if slices.ContainsFunc(
			manifest.Publications,
			func(next ingressexecution.PrivateEdgePublication) bool {
				return next.Capture == active && next.RouteKey == incumbent.RouteKey && next.Origin.Serving &&
					next.Origin.Host == incumbent.Origin.Host &&
					next.Origin.Path == incumbent.Origin.Path &&
					next.Origin.ReleaseID != move.SourceReleaseID
			},
		) {
			return MoveDrain{
				TaskID:      move.TaskID,
				Source:      move.Source,
				Replacement: active,
				ReleaseID:   move.SourceReleaseID,
				RouteKey:    incumbent.RouteKey,
				Process:     move.Process,
				Manifest:    observed,
			}, incumbent, true
		}
	}
	return empty, noRoute, false
}

func PrepareMoveDrain(state State, proof MoveDrain) (workqueue.Change, error) {
	expected, _, found := state.MoveDrainTarget()
	if !found || expected != proof {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"drain does not match the held Move and settled replacement",
		)
	}
	value, err := recordcodec.Encode(moveDrainKind, proof)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := MoveDrainKey(proof.TaskID)
	return workqueue.Change{
		Conditions: []keyvalue.Condition{
			{Key: key},
			{Key: Key(state.HostID), ModRevision: state.Revision},
		},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}, nil
}

func (repository *Repository) ReadMoveDrainAt(ctx context.Context, state State, revision int64,
) (keyvalue.Versioned[MoveDrain], error) {
	var empty keyvalue.Versioned[MoveDrain]
	expected, _, found := state.MoveDrainTarget()
	if !found || revision < state.Revision {
		return empty, errs.New(errs.KindStateConflict, "Move has no exact settled edge to drain")
	}
	key := MoveDrainKey(expected.TaskID)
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
	proof, err := recordcodec.Decode[MoveDrain](value.Value, moveDrainKind)
	if err != nil || value.Key != key || value.ModRevision <= state.Revision ||
		value.ModRevision > revision ||
		proof != expected {
		return empty, errs.New(
			errs.KindStateConflict,
			"saved drain no longer belongs to this Move receipt",
		)
	}
	return keyvalue.Versioned[MoveDrain]{
		Record:       proof,
		Revision:     value.ModRevision,
		ReadRevision: revision,
	}, nil
}

// PrepareMoveRetirement removes only the reservation and its consumed drain
// proof. The caller must join this fragment with the source Agent's final
// absence proof and Work completion.
func (repository *Repository) PrepareMoveRetirement(
	ctx context.Context,
	hostID, taskID string,
	revision int64,
) (workqueue.Change, error) {
	state, err := repository.ReadAt(ctx, hostID, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if state.Move == nil || state.Move.TaskID != taskID {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Move retirement requires its held ingress",
		)
	}
	drain, err := repository.ReadMoveDrainAt(ctx, state, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if drain.Revision <= 0 {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Move retirement requires its acknowledged drain",
		)
	}
	state.Move = nil
	value, err := recordcodec.Encode(stateKind, state)
	if err != nil {
		return workqueue.Change{}, err
	}
	key, drainKey := Key(hostID), MoveDrainKey(taskID)
	return workqueue.Change{
		Conditions: []keyvalue.Condition{
			{Key: key, ModRevision: state.Revision},
			{Key: drainKey, ModRevision: drain.Revision},
		},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: key, Value: value},
			{Type: keyvalue.MutationDelete, Key: drainKey},
		},
	}, nil
}
