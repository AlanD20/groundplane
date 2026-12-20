package backingchange

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// BACK-16 covers preserving the exact serving PostgreSQL runtime. A consumed
// restart grant cannot cause another update after the original Agent exits.
func TestManagedPostgresRestartDispatchIsSingleAndBoundToVerifiedServing(t *testing.T) {
	ref, loaded, state, before, at := managedRestartFixture(t)
	guards := []keyvalue.Condition{
		{Key: managedPostgresRestartActionKey(ref.WorkID)},
		{Key: ManagedPostgresRestartPolicyReceiptKey(ref.WorkID)},
	}
	lookup, err := prepareManagedPostgresRestartDispatch(ref, loaded, ref.Executor, state, nil, at, guards)
	if err != nil || !lookup.Absent || len(lookup.Change.Mutations) != 0 {
		t.Fatalf("restart lookup dispatched an effect: %v", err)
	}
	fresh, err := prepareManagedPostgresRestartDispatch(ref, loaded, ref.Executor, state, &before, at, guards)
	if err != nil || fresh.Absent || fresh.ReplayRevision != 0 || !fresh.AdmittedAt.Equal(at) ||
		!fresh.ExpiresAt.Equal(loaded.view.Attempt.Attempt.Deadline) || len(fresh.Change.Mutations) != 1 ||
		fresh.Change.Mutations[0].Key != managedPostgresRestartActionKey(
			ref.WorkID,
		) || !slices.Equal(fresh.Change.Conditions, guards) {
		t.Fatalf("first dispatch was not bound to action absence and forward deadline: %v", err)
	}
	state.ActionRevision, state.AdmittedAt, state.ExpiresAt = state.Basis.ServingRevision+2, fresh.AdmittedAt, fresh.ExpiresAt
	newAgent := ref.Executor
	newAgent.Generation++
	guards[0].ModRevision = state.ActionRevision
	replay, err := prepareManagedPostgresRestartDispatch(
		ref,
		loaded,
		newAgent,
		state,
		&before,
		fresh.ExpiresAt.Add(time.Second),
		guards,
	)
	if err != nil || replay.Absent || replay.ReplayRevision != state.ActionRevision ||
		!replay.ExpiresAt.Equal(state.ExpiresAt) ||
		len(replay.Change.Mutations) != 0 ||
		!slices.Equal(replay.Change.Conditions, guards) {
		t.Fatalf("replacement did not reopen the consumed dispatch as readback-only: %v", err)
	}
}

func TestManagedPostgresRestartRejectsDifferentProcessEpochAndPolicy(t *testing.T) {
	ref, loaded, state, before, at := managedRestartFixture(t)
	for name, mutate := range map[string]func(*ManagedPostgresRestartObservation){
		"foreign container": func(observed *ManagedPostgresRestartObservation) {
			observed.Serving.Candidate.Prepared.ContainerID = strings.Repeat("d", 64)
		},
		"restarted process": func(observed *ManagedPostgresRestartObservation) { observed.Serving.PostmasterStartedAt = at },
		"wrong endpoint epoch": func(observed *ManagedPostgresRestartObservation) {
			observed.EndpointEpoch++
		},
		"wrong proxy config": func(observed *ManagedPostgresRestartObservation) { observed.ConfigSHA256 = strings.Repeat("e", 64) },
		"unreviewed policy": func(observed *ManagedPostgresRestartObservation) {
			observed.Policy = change.RestartPolicy{Name: "always"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			observed := before
			mutate(&observed)
			if _, err := prepareManagedPostgresRestartDispatch(ref, loaded, ref.Executor, state, &observed, at, nil); err == nil {
				t.Fatal("mismatched restart preflight acquired dispatch authority")
			}
			if name != "unreviewed policy" {
				observed.Policy = state.Basis.Policy
			}
			if matchesManagedPostgresRestartObservation(state.Basis, observed, state.Basis.Policy, at) {
				t.Fatal("mismatched post-update physical readback satisfied settlement")
			}
		})
	}
	after := before
	after.Policy = state.Basis.Policy
	if !matchesManagedPostgresRestartObservation(state.Basis, after, state.Basis.Policy, at) ||
		matchesManagedPostgresRestartObservation(state.Basis, before, state.Basis.Policy, at) {
		t.Fatal("settlement failed to distinguish the reviewed enabled policy from the temporary restart fence")
	}
}

func managedRestartFixture(
	t *testing.T,
) (AttemptRef, snapshot, ManagedPostgresRestartSnapshot, ManagedPostgresRestartObservation, time.Time) {
	t.Helper()
	at := time.Date(2026, 12, 6, 17, 0, 0, 0, time.UTC)
	ref := AttemptRef{
		TaskID:    ids.New(ids.KindTask),
		WorkID:    ids.New(ids.KindWorkItem),
		AttemptID: ids.New(ids.KindAttempt),
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	volume := ids.New(ids.KindVolume)
	candidate := executionplan.StartedBackingPostgresCandidate{Prepared: executionplan.DormantBackingCandidate{
		Input: testInput("b"), ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("a", 64),
		LocalImageID: "sha256:" + strings.Repeat("b", 64), ConfigSHA256: sha256.Sum256([]byte("candidate")),
		DataVolumeID: volume, DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 9, DataInode: 12},
		StartedAt: at.Add(-time.Minute), Network: network, NetworkID: strings.Repeat("a", 64),
		EndpointID: strings.Repeat("b", 64), Address: "10.40.1.5"}
	basis := ManagedPostgresRestartBasis{
		ServingRevision: 40,
		ServingProof:    testInput("a"),
		SwitchProof:     testInput("b"),
		EndpointInput:   testInput("c"),
		Serving: executionplan.PostgresServingObservation{
			Candidate:           candidate,
			PostmasterStartedAt: candidate.StartedAt,
			ServerVersion:       "16.12",
			ObservedAt:          at.Add(-5 * time.Second),
		},
		EndpointEpoch: 5,
		ConfigSHA256:  strings.Repeat("a", 64),
		Policy:        change.RestartPolicy{Name: "unless-stopped"},
	}
	before := ManagedPostgresRestartObservation{Serving: basis.Serving, EndpointEpoch: basis.EndpointEpoch,
		ConfigSHA256: basis.ConfigSHA256, Policy: change.RestartPolicy{Name: "no"}}
	before.Serving.ObservedAt = at.Add(-time.Second)
	loaded := snapshot{
		view: workqueue.ResumeView{
			Attempt: workqueue.AttemptSnapshot{Attempt: workexecution.Attempt{Deadline: at.Add(time.Minute)}},
			Work: workqueue.View{
				Task: workqueue.TaskSnapshot{Task: workexecution.Task{Deadline: at.Add(time.Hour)}},
			},
		},
	}
	return ref, loaded, ManagedPostgresRestartSnapshot{Basis: basis}, before, at
}
