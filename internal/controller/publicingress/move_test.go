package publicingress

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyMoveRetainsIngress(
	ctx context.Context,
	t *testing.T,
	service *Service,
	store *memoryStore,
	before storage.State,
	normal Preview,
	desired Desired,
	reservation storage.MoveReservation,
) {
	t.Helper()
	observer := &moveObserverFixture{process: reservation.Process}
	service.ConfigureMoveObservations(observer)
	guards := []keyvalue.Condition{{Key: "/origin-authority", ModRevision: 1}}
	wrong := reservation
	wrong.SourceReleaseID = ids.New(ids.KindDeployment)
	if _, err := service.PrepareReserveMove(ctx, before.HostID, before.Revision, wrong, guards); err == nil {
		t.Fatal("move reserved an unrelated source Release")
	}
	observer.process[0]++
	if _, err := service.PrepareReserveMove(ctx, before.HostID, before.Revision, reservation, guards); err == nil {
		t.Fatal("move reserved an edge process that had already changed")
	}
	observer.process = reservation.Process
	change, err := service.PrepareReserveMove(
		ctx,
		before.HostID,
		before.Revision,
		reservation,
		guards,
	)
	if err != nil {
		t.Fatal(err)
	}
	competing := reservation
	competing.TaskID = ids.New(ids.KindTask)
	loser, err := service.PrepareReserveMove(ctx, before.HostID, before.Revision, competing, guards)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	if result, err := store.Transact(ctx, loser.Conditions, loser.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("competing move changed the retained source: %v, %v", result.Succeeded, err)
	}
	if _, _, err := service.PrepareBegin(ctx, before.HostID, ids.New(ids.KindTask), normal.Revision,
		normal.ReviewToken, desired); err == nil {
		t.Fatal("ordinary Apply used a review captured before the move hold")
	}
	if _, err := service.Preflight(ctx, before.HostID, desired); err == nil {
		t.Fatal("ordinary ingress preview was still available during a move")
	}
	before, err = service.Read(ctx, before.HostID)
	if err != nil || before.Move == nil || *before.Move != reservation {
		t.Fatalf("move did not retain its immutable source: %v", err)
	}
	if replay, err := service.PrepareReserveMove(ctx, before.HostID, before.Revision, reservation, guards); err != nil ||
		len(replay.Mutations) != 0 {
		t.Fatalf("exact move reservation did not replay without mutation: %v", err)
	}

	if _, _, err := service.PrepareMoveDrain(ctx, before.HostID, reservation.TaskID); err == nil {
		t.Fatal("unmoved source could produce drain evidence")
	}
	replacement := ids.New(ids.KindDeployment)
	service.ConfigureMoveCutover(
		func(_ context.Context, state storage.State, candidate ingressexecution.Receipt) (
			*ingressexecution.PrivateEdgeUpdate, []keyvalue.Condition, error,
		) {
			update := &ingressexecution.PrivateEdgeUpdate{
				PreviousGeneration: state.PrivateEdge.Generation,
				PreviousDigest:     state.PrivateEdge.Digest,
				Manifest: ingressexecution.PrivateEdgeManifest{
					Generation: state.PrivateEdge.Generation + 1,
				},
			}
			for _, binding := range state.Applied.PrivateEdge.Manifest.Publications {
				if binding.Capture != reservation.Source {
					continue
				}
				update.Manifest.Publications = append(update.Manifest.Publications, binding)
				binding.Capture = candidate
				binding.Origin.ReleaseID = replacement
				update.Manifest.Publications = append(update.Manifest.Publications, binding)
			}
			return update, guards, nil
		},
	)
	if _, _, err := service.PrepareMoveCutover(ctx, before.HostID, competing.TaskID); err == nil {
		t.Fatal("a different Task staged a private publication under the move hold")
	}
	pending, change, err := service.PrepareMoveCutover(ctx, before.HostID, reservation.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(pending.Configuration, before.Applied.Configuration) ||
		pending.Digest != before.Applied.Digest {
		t.Fatal("endpoint-only cutover changed Caddy configuration")
	}
	commitChange(t, store, change)
	observer.process[0]++
	if _, _, err := service.PrepareAuthorize(ctx, before.HostID, pending.TaskID); err == nil {
		t.Fatal("edge activation admitted a different process after staging")
	}
	observer.process = reservation.Process
	stagedRelease := replacement
	replacement = ids.New(ids.KindDeployment)
	if _, _, err := service.PrepareAuthorize(ctx, before.HostID, pending.TaskID); err == nil {
		t.Fatal("edge activation admitted a changed destination after staging")
	}
	replacement = stagedRelease
	_, change, err = service.PrepareAuthorize(ctx, before.HostID, pending.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	manifest, err := pending.PrivateEdge.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	candidate := ingressexecution.Receipt{
		RuntimeID: reservation.Source.RuntimeID, Revision: pending.Revision, Digest: pending.Digest,
	}
	change, err = service.PrepareSettle(
		ctx,
		before.HostID,
		pending.TaskID,
		storage.Receipt(candidate),
		&manifest,
	)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	settled, err := service.Read(ctx, before.HostID)
	if err != nil || settled.Move == nil || *settled.Move != reservation ||
		settled.Pending != nil ||
		settled.Active == nil ||
		ingressexecution.Receipt(*settled.Active) != candidate {
		t.Fatalf("edge acknowledgement lost the source hold: %v", err)
	}
	if _, err := service.Preflight(ctx, before.HostID, desired); err == nil {
		t.Fatal("a settled edge publication released the source before cleanup")
	}
	cleared := settled
	cleared.Move = nil
	if _, err := service.repository.PrepareReplace(ctx, settled, cleared, nil); err == nil {
		t.Fatal("an ordinary ingress write dropped the source hold")
	}
	repository := storage.NewRepository(store)
	if _, err := repository.PrepareMoveRetirement(
		ctx, settled.HostID, reservation.TaskID, store.revision,
	); err == nil {
		t.Fatal("ingress retirement accepted a Move without a durable drain")
	}
	observer.remaining = 2
	if remaining, drain, err := service.PrepareMoveDrain(ctx, settled.HostID, reservation.TaskID); err != nil ||
		remaining != 2 ||
		len(drain.Mutations) != 0 {
		t.Fatalf("active requests did not block drain: %d/%v", remaining, err)
	}
	observer.remaining = 0
	observer.process[0]++
	if _, _, err := service.PrepareMoveDrain(ctx, settled.HostID, reservation.TaskID); err == nil {
		t.Fatal("a replacement process proved drain")
	}
	observer.process = reservation.Process
	remaining, drain, err := service.PrepareMoveDrain(ctx, settled.HostID, reservation.TaskID)
	if err != nil || remaining != 0 {
		t.Fatalf("exact zero-drain observation failed: %d/%v", remaining, err)
	}
	commitChange(t, store, drain)
	if proof, err := repository.ReadMoveDrainAt(ctx, settled, store.revision); err != nil ||
		proof.Record.Replacement != candidate || proof.Record.Source != reservation.Source ||
		proof.Record.Process != reservation.Process || proof.Record.ReleaseID != reservation.SourceReleaseID {
		t.Fatalf("saved drain could not recover the exact proof: %v", err)
	}
	if _, err := repository.PrepareMoveRetirement(ctx, settled.HostID, competing.TaskID, store.revision); err == nil {
		t.Fatal("another Task could release the held Move")
	}
	retired, err := repository.PrepareMoveRetirement(
		ctx,
		settled.HostID,
		reservation.TaskID,
		store.revision,
	)
	if err != nil {
		t.Fatal(err)
	}
	drainKey := storage.MoveDrainKey(reservation.TaskID)
	savedDrain := store.records[drainKey]
	commitChange(t, store, workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: drainKey, ModRevision: savedDrain.ModRevision}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: drainKey, Value: slices.Clone(savedDrain.Value)},
		},
	})
	if result, err := store.Transact(ctx, retired.Conditions, retired.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("stale retirement consumed a newer drain record: %v/%v", result, err)
	}
	keyvalue.ClearMutationValues(retired.Mutations)
	retired, err = repository.PrepareMoveRetirement(
		ctx,
		settled.HostID,
		reservation.TaskID,
		store.revision,
	)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, retired)
	after, err := service.Read(ctx, before.HostID)
	if err != nil || after.Move != nil || after.Active == nil || *after.Active != *settled.Active ||
		after.PrivateEdge == nil || *after.PrivateEdge != manifest {
		t.Fatalf("retirement changed the serving ingress: %v", err)
	}
	if _, err := service.Preflight(ctx, before.HostID, desired); err != nil {
		t.Fatalf("settled Move continued to block ingress changes: %v", err)
	}
}

type moveObserverFixture struct {
	process   [16]byte
	remaining uint64
}

func (observer *moveObserverFixture) ObservePrivateEdgeProcess(
	context.Context,
	ingressexecution.PrivateEdgePublication,
) ([16]byte, error) {
	return observer.process, nil
}

func (observer *moveObserverFixture) ObservePrivateEdgeDrain(
	_ context.Context,
	_ ingressexecution.Receipt,
	_ ingressexecution.PrivateEdgePublication,
	process [16]byte,
	_ ingressexecution.PrivateEdgeObservation,
) (uint64, error) {
	if process != observer.process {
		return 0, conflict("edge process changed in the fixture")
	}
	return observer.remaining, nil
}

func (observer *moveObserverFixture) ObserveRestoredCandidateDrain(
	_ context.Context,
	witness ingressexecution.RestoredCandidateDrain,
) (uint64, error) {
	if witness.Process != observer.process {
		return 0, conflict("edge process changed in the fixture")
	}
	return observer.remaining, nil
}
