package publicingress

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type MoveObserver interface {
	ObserveRestoredCandidateDrain(
		context.Context,
		ingressexecution.RestoredCandidateDrain,
	) (uint64, error)
	ObservePrivateEdgeProcess(
		context.Context,
		ingressexecution.PrivateEdgePublication,
	) ([16]byte, error)
	ObservePrivateEdgeDrain(
		context.Context,
		ingressexecution.Receipt,
		ingressexecution.PrivateEdgePublication,
		[16]byte,
		ingressexecution.PrivateEdgeObservation,
	) (uint64, error)
}

func (service *Service) ConfigureMoveObservations(observer MoveObserver) {
	service.moveObserver = observer
}

// ObserveMoveIncumbent returns the managed process serving the exact applied
// incumbent. Reservation publication must compare the same state revision.
func (service *Service) ObserveMoveIncumbent(ctx context.Context, state storage.State,
	environmentID, releaseID string,
) ([16]byte, error) {
	var empty [16]byte
	serving := state.ServingPrivateEdge()
	if service.moveObserver == nil || state.Revision <= 0 || state.Pending != nil || state.Active == nil ||
		state.Applied == nil ||
		serving == nil {
		return empty, conflict("Move requires a live settled private edge")
	}
	active := ingressexecution.Receipt(*state.Active)
	for _, binding := range serving.Manifest.Publications {
		if binding.Capture == active && binding.Origin.Serving &&
			binding.Origin.ReleaseID == releaseID &&
			slices.Contains(
				state.Applied.Claims,
				storage.Claim{Hostname: binding.Origin.Host, EnvironmentID: environmentID},
			) {
			return service.moveObserver.ObservePrivateEdgeProcess(ctx, binding)
		}
	}
	return empty, conflict("Move has no acknowledged incumbent on its reserved edge")
}

// PrepareMoveDrain checks once through the managed process. The caller can
// publish the returned zero-drain proof with source cleanup preparation.
func (service *Service) PrepareMoveDrain(ctx context.Context, hostID, taskID string,
) (uint64, workqueue.Change, error) {
	state, err := service.Read(ctx, hostID)
	if err != nil {
		return 0, workqueue.Change{}, err
	}
	proof, incumbent, found := state.MoveDrainTarget()
	if service.moveObserver == nil || !found || proof.TaskID != taskID {
		return 0, workqueue.Change{}, conflict(
			"Move has no settled private replacement to verify drain",
		)
	}
	remaining, err := service.moveObserver.ObservePrivateEdgeDrain(ctx,
		proof.Replacement, incumbent, proof.Process, proof.Manifest)
	if err != nil || remaining != 0 {
		return remaining, workqueue.Change{}, err
	}
	change, err := storage.PrepareMoveDrain(state, proof)
	return 0, change, err
}
