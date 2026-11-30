package gitpreview

import (
	"math"
	"slices"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// ExplicitCleanupProof is supplied only by the corresponding native owner
// after proving no same-Task Retry can reopen its failed effect.
type ExplicitCleanupProof struct {
	Stage      Stage
	Conditions []keyvalue.Condition
}

func (snapshot Snapshot) Revision() int64 { return snapshot.stateRevision }

// PrepareExplicitCleanupRetry advances one reviewed cleanup attempt together
// with the caller's receipt. It does not change generation, quota, lease, or
// retained history. The worker publishes the next cleanup under the new fence.
func (snapshot Snapshot) PrepareExplicitCleanupRetry(
	proof ExplicitCleanupProof,
) (workqueue.Change, error) {
	state := snapshot.state
	if snapshot.stateRevision <= 0 || snapshot.ownedRevision <= 0 || state.Phase != PhaseCleanupFailed ||
		state.CleanupFailureTaskID == "" ||
		state.CleanupAttempt == math.MaxUint64 ||
		proof.Stage != StageWithdrawHostname && proof.Stage != StageDeleteEnvironment {
		return workqueue.Change{}, stateConflict()
	}
	exactTask := keyvalue.Condition{
		Key:         workqueue.TaskKey(state.CleanupFailureTaskID),
		ModRevision: state.CleanupFailureRevision,
	}
	if !slices.Contains(proof.Conditions, exactTask) {
		return workqueue.Change{}, nativeMismatch()
	}
	state.Phase = PhaseClosing
	state.CleanupAttempt++
	if proof.Stage == StageDeleteEnvironment {
		state.RemovalAttempt++
	}
	state.CleanupFailureTaskID, state.CleanupFailureRevision = "", 0
	if !state.valid() {
		return workqueue.Change{}, nativeMismatch()
	}
	raw, err := recordcodec.Encode(stateKind, state)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{
		Conditions: append(
			slices.Clone(proof.Conditions),
			snapshot.stateCondition(),
			keyvalue.Condition{
				Key:         ownedKey(snapshot.identity),
				ModRevision: snapshot.ownedRevision,
			},
		),
		Mutations: []keyvalue.Mutation{put(snapshot.stateKey(), raw)},
	}, nil
}
