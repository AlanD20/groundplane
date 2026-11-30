package etcd

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
)

func TestGitGroupFenceTracksCanonicalReleasePublication(t *testing.T) {
	for _, preserve := range []bool{false, true} {
		name := "serving projection advances"
		if preserve {
			name = "isolated history preserves incumbent"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			store := &releaseRenderInputTestStore{newMemoryTaskStore()}
			ledger := &ReleaseLedger{store: store}
			ready := moveDestinationFixture(t)
			move := ready.Reservation
			scope := workexecution.Scope{TenantID: ids.New(ids.KindTenant), ProjectID: ids.New(ids.KindProject),
				EnvironmentID: move.EnvironmentID}
			incumbent := domain.ServiceProjection{EnvironmentID: move.EnvironmentID, ServiceID: move.ServiceID,
				ServingReleaseID: move.SourceReleaseID, CurrentSuccessfulReleaseID: move.SourceReleaseID, Revision: 1}
			projectionKey := releases.ReleaseProjectionKey(move.ServiceID)
			value, err := releases.EncodeReleaseRecord("service-release-projection", incumbent)
			if err != nil {
				t.Fatal(err)
			}
			ready.SourceProjection, err = store.Put(ctx, projectionKey, value)
			if err != nil {
				t.Fatal(err)
			}
			seedMoveDiscardReleaseHistory(t, store, ready, scope)
			revision := store.revision
			authority := gitgroupauthority.Environment(move.EnvironmentID)
			guard, err := gitgroupauthority.ReadAt(ctx, store, revision, authority)
			if err != nil {
				t.Fatal(err)
			}
			capture := ready.history()
			if preserve {
				capture.Outcome, capture.ServeCandidate, capture.PreserveProjection = domain.StateAborted, false, true
			}
			change, err := ledger.prepareReleaseHistoryAt(
				ctx,
				capture,
				revision,
				ready.Runtime.Source.AcknowledgedAt.Add(time.Second),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer keyvalue.ClearMutationValues(change.Mutations)
			committed, err := store.Transact(ctx, change.Conditions, change.Mutations)
			if err != nil || !committed.Succeeded {
				t.Fatalf("Release history publication: %+v, %v", committed, err)
			}
			observed, err := store.GetMany(
				ctx,
				keyvalue.GetManyRequest{Keys: []string{projectionKey, authority.Key()}, Revision: committed.Revision},
			)
			if err != nil || observed == nil || len(observed.Values) != 2 || observed.Values[0] == nil {
				t.Fatalf("canonical Release authority readback: %v", err)
			}
			defer keyvalue.ClearValues(observed.Values)
			if preserve {
				if observed.Values[0].ModRevision != ready.SourceProjection || observed.Values[1] != nil {
					t.Fatal("isolated history invalidated incumbent authority")
				}
			} else if observed.Values[0].ModRevision != committed.Revision || observed.Values[1] == nil ||
				observed.Values[1].ModRevision != committed.Revision {
				t.Fatal("serving projection and Environment fence did not advance atomically")
			}
			activation, err := store.Transact(ctx, guard, []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: "/test/group-activation", Value: []byte("admitted"),
			}})
			if err != nil || activation.Succeeded != preserve {
				t.Fatalf("staged Group admission under original fence = %t, %v", activation.Succeeded, err)
			}
		})
	}
}
