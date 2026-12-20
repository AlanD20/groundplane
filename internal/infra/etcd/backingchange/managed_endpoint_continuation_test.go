package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestManagedEndpointContinuationRequiresExactDispatchAndExpiry(t *testing.T) {
	_, _, forward, now := nativeCutoverFixture(t)
	replacement := forward.Executor
	replacement.Generation++
	effect := change.Effect{Step: change.SwitchEndpoint, Sequence: 5, EndpointEpoch: 2}
	authority := testInput("7")
	candidate := executionplan.StartedBackingPostgresCandidate{StartedAt: now.Add(-time.Minute), EndpointID: "captured"}
	key := managedEndpointContinuationKey(forward.WorkID, replacement.Generation)
	for _, trial := range []struct {
		name          string
		rowRevision   int64
		priorDispatch int64
		change        func(*managedEndpointContinuation)
		wantErr       bool
	}{
		{name: "first dispatch and grant committed together", rowRevision: 20},
		{name: "renewal pinned to immutable dispatch", rowRevision: 22, priorDispatch: 20},
		{name: "fabricated late first dispatch", rowRevision: 21, wantErr: true},
		{name: "renewal points at another dispatch", rowRevision: 22, priorDispatch: 19, wantErr: true},
		{name: "replacement generation changed", rowRevision: 20, change: func(record *managedEndpointContinuation) {
			record.Replacement.Generation++
		}, wantErr: true},
		{name: "expiry extended beyond its exact window", rowRevision: 20, change: func(record *managedEndpointContinuation) {
			record.ExpiresAt = record.ExpiresAt.Add(time.Second)
		}, wantErr: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			record := managedEndpointContinuation{
				Forward:               forward,
				Replacement:           replacement,
				Effect:                effect,
				Authority:             authority,
				Candidate:             candidate,
				GrantRevision:         19,
				PriorDispatchRevision: trial.priorDispatch,
				IssuedAt:              now,
				ExpiresAt:             now.Add(managedEndpointContinuationTTL),
			}
			if trial.change != nil {
				trial.change(&record)
			}
			raw, err := encode(managedEndpointContinuationKind, record)
			if err != nil {
				t.Fatal(err)
			}
			row := &keyvalue.KeyValue{Key: key, ModRevision: trial.rowRevision, Version: 1, Value: raw}
			_, err = openManagedEndpointContinuation(
				row,
				key,
				25,
				forward,
				replacement,
				effect,
				authority,
				candidate,
				19,
				20,
				now,
			)
			if (err != nil) != trial.wantErr {
				t.Fatalf("unexpected result reopening continuation: %v", err)
			}
		})
	}
}
