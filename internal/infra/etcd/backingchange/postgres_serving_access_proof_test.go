package backingchange

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresServingAccessProofRetainsOnlyExactConsumerMatrix(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	grantKey := GrantKey(ref.WorkID, 6)
	grant := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: grantKey, Value: []byte("current serving grant"),
	}}})
	guards := []keyvalue.Condition{{Key: grantKey, ModRevision: grant}}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	volume := ids.New(ids.KindVolume)
	endpointProof := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	request := postgrescandidateaccess.ServingRequest{GrantRevision: grant, EndpointProof: endpointProof,
		Observation: executionplan.PostgresServingObservation{ServerVersion: "16.13", ObservedAt: now.Add(time.Second),
			PostmasterStartedAt: now.Add(time.Millisecond), Candidate: executionplan.StartedBackingPostgresCandidate{
				Prepared: executionplan.DormantBackingCandidate{
					Input: endpointProof, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("b", 64),
					LocalImageID: "sha256:" + strings.Repeat(
						"c",
						64,
					), ConfigSHA256: sha256.Sum256([]byte("generated config")),
					DataVolumeID: volume, DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
				},
				StartedAt: now, Network: network, NetworkID: strings.Repeat("d", 64), EndpointID: strings.Repeat("e", 64), Address: "10.10.0.2",
			}},
	}
	proof := postgrescandidateaccess.ServingAccessProof{
		EndpointProof: endpointProof, Review: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("f", 64)},
		Serving: request.Observation, ChecksSHA256: strings.Repeat("1", 64), CheckCount: 2,
	}
	at, deadline := now.Add(5*time.Second), now.Add(time.Minute)
	if _, err := repository.RequirePostgresServingAccessProof(ctx, ref.WorkID, store.revision, grant, 0, endpointProof,
		proof.Review, proof.Serving, deadline); err == nil {
		t.Fatal("terminal receipt accepted without protected serving checkpoint")
	}
	prepared, err := repository.PreparePostgresServingAccessProof(
		ctx,
		ref,
		store.revision,
		request,
		proof,
		guards,
		at,
		deadline,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("valid bounded proof could not prepare checkpoint: %v", err)
	}
	checkpoint := store.commit(t, prepared.Change)
	proof.Serving.ObservedAt = proof.Serving.ObservedAt.Add(time.Millisecond)
	replay, err := repository.PreparePostgresServingAccessProof(
		ctx,
		ref,
		store.revision,
		request,
		proof,
		guards,
		at,
		deadline,
	)
	if err != nil || replay.ReplayRevision != checkpoint || len(replay.Change.Mutations) != 0 ||
		replay.Observation.ObservedAt != request.Observation.ObservedAt {
		t.Fatalf("new readback did not recover exact first durable evidence: %v", err)
	}
	guard, err := repository.RequirePostgresServingAccessProof(
		ctx,
		ref.WorkID,
		store.revision,
		grant,
		0,
		endpointProof,
		proof.Review,
		proof.Serving,
		deadline,
	)
	if err != nil || len(guard) != 1 || guard[0].ModRevision != checkpoint {
		t.Fatalf("terminal serving receipt lost exact proof checkpoint guard: %v", err)
	}
	if _, err := repository.RequirePostgresServingAccessProof(ctx, ref.WorkID, store.revision, grant, checkpoint, endpointProof,
		proof.Review, proof.Serving, deadline); err == nil {
		t.Fatal("terminal receipt accepted a concurrently written access proof")
	}
	receipt := store.commit(t, workqueue.Change{Conditions: guard, Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: ReceiptKey(ref.WorkID, 6), Value: []byte("current serving receipt"),
	}}})
	if exact, err := repository.RequirePostgresServingAccessProof(ctx, ref.WorkID, store.revision, grant, receipt, endpointProof,
		proof.Review, proof.Serving, deadline); err != nil ||
		!slices.Equal(exact, guard) {
		t.Fatalf("terminal receipt did not retain the pre-receipt access proof: %v", err)
	}
	refreshed := proof.Serving
	refreshed.ObservedAt = deadline.Add(time.Second)
	if exact, err := repository.RequirePostgresServingAccessProof(ctx, ref.WorkID, store.revision, grant, receipt, endpointProof,
		proof.Review, refreshed, deadline); err != nil ||
		!slices.Equal(exact, guard) {
		t.Fatalf("replacement readback lost the same process's timely credential proof: %v", err)
	}
	if _, err := repository.RequirePostgresServingAccessProof(ctx, ref.WorkID, store.revision, grant, receipt, endpointProof,
		proof.Review, refreshed, request.Observation.ObservedAt); err == nil {
		t.Fatal("replacement readback accepted a credential proof outside the original deadline")
	}
	foreign := proof
	foreign.ChecksSHA256 = strings.Repeat("2", 64)
	if _, err := repository.PreparePostgresServingAccessProof(ctx, ref, store.revision, request, foreign, guards, at, deadline); err == nil {
		t.Fatal("replaced check digest was accepted on replay")
	}
	foreign = proof
	foreign.Serving.Candidate.Address = "10.10.0.3"
	if _, err := repository.RequirePostgresServingAccessProof(ctx, ref.WorkID, store.revision, grant, receipt, endpointProof,
		proof.Review, foreign.Serving, deadline); err == nil {
		t.Fatal("a different endpoint reused the verified access checkpoint")
	}
}
