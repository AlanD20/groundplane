package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedPostgresReplicationStandby(t *testing.T, store *mvccStore, ref AttemptRef, verifyRevision int64,
	launch PreparedPostgresReplicationStandbyLaunch,
) {
	t.Helper()
	ctx := t.Context()
	recorded := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	repo, err := NewRepository(recorded)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repo.load(ctx, ref, recorded.revision)
	if err != nil {
		t.Fatal(err)
	}
	deadline := loaded.view.Attempt.Attempt.Deadline
	startAt := launch.RecordedAt.Add(time.Second)
	startup := change.PostgresReplicationStandbyObservation{
		LaunchRevision: launch.ReplayRevision, StartedAt: startAt, ObservedAt: startAt.Add(time.Second),
		NetworkID: launch.Launch.NetworkID, EndpointID: strings.Repeat("a", 64),
		Address: launch.Launch.Address, Replay: postgres16protocol.PhysicalReplay{
			Before: launch.SourceFloor, After: launch.SourceFloor, ServerVersion: "16.13", InRecovery: true,
			ReplayPauseState: "not paused", ReceiverStatus: "streaming", ReceiverTimeline: launch.SourceFloor.Timeline,
			ReceiverFlushLSN: launch.SourceFloor.FlushLSN, ReplayLSN: launch.SourceFloor.FlushLSN,
		},
	}
	prepared, err := repo.PreparePostgresReplicationStandbyObservation(
		ctx,
		ref,
		recorded.revision,
		verifyRevision,
		&startup,
		startup.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	startupRevision := recorded.commit(t, prepared.Change)
	keys := []string{
		postgresReplicationStandbyCreateKey(ref.WorkID), postgresReplicationStandbyCreatedKey(ref.WorkID),
		postgresReplicationStandbyLaunchKey(ref.WorkID), postgresReplicationStandbyObservationKey(ref.WorkID),
	}
	markFixtureFirstVersion(recorded, keys[3])
	opts := []struct {
		name string
		rows int
	}{{"unobserved Create", 1}, {"confirmed Create only", 2}, {"consumed Start", 3}, {"startup readback", 4}}
	for _, opt := range opts {
		t.Run(opt.name, func(t *testing.T) {
			branch := &mvccStore{records: maps.Clone(recorded.records), revision: recorded.revision}
			for _, key := range keys[opt.rows:] {
				delete(branch.records, key)
			}
			candidate, err := NewRepository(branch)
			if err != nil {
				t.Fatal(err)
			}
			replacement := ref.Executor
			replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
			at := deadline.Add(time.Second)
			if _, err := candidate.ReadInterruptedPostgresReplicationStandby(ctx, ref, branch.revision, replacement, at); err == nil {
				t.Fatal("an unauthenticated replacement reopened standby")
			}
			installPostgresReplicationInterruptionReplacement(t, branch, replacement)
			if _, err := candidate.ReadInterruptedPostgresReplicationStandby(ctx, ref, branch.revision, replacement, deadline.Add(-time.Nanosecond)); err == nil {
				t.Fatal("replacement reopened the original attempt's dispatch window")
			}
			scope, err := candidate.ReadInterruptedPostgresReplicationStandby(
				ctx,
				ref,
				branch.revision,
				replacement,
				at,
			)
			if err != nil || scope.Replacement != replacement ||
				scope.SourceReceiptRevision <= scope.Install.Revision ||
				scope.Create.Revision <= scope.SourceReceiptRevision ||
				!scope.Create.Replay ||
				scope.CreateEvidence.Validate() != nil {
				t.Fatalf("standby recovery did not reopen the exact Create and source receipt: %v", err)
			}
			if (opt.rows >= 2 && (scope.CreatedRevision != launch.preparation.ReplayRevision || scope.Created != launch.preparation.Created ||
				scope.CreatedEvidence != launch.preparation.Evidence || scope.Preparation != launch.preparation.Preparation)) ||
				(opt.rows < 2 && scope.CreatedRevision != 0) ||
				(opt.rows < 3 && scope.LaunchRevision != 0) ||
				(opt.rows >= 3 && (scope.LaunchRevision != launch.ReplayRevision || scope.Launch != launch.Launch ||
					!scope.LaunchRecordedAt.Equal(launch.RecordedAt) || !scope.LaunchExpiresAt.Before(at))) ||
				(opt.rows < 4 && scope.StartupRevision != 0) ||
				(opt.rows >= 4 && (scope.StartupRevision != startupRevision || scope.Startup != startup || scope.StartupEvidence != prepared.Evidence)) {
				t.Fatal("standby recovery invented or lost a forward effect")
			}
			if err := candidate.confirmGrantReplay(ctx, scope.Conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
				t.Fatalf("standby readback's exact comparisons could not commit: %v", err)
			}
			if _, err := candidate.ReadInterruptedPostgresReplicationProtectedSource(ctx, ref, branch.revision, replacement, at); err == nil {
				t.Fatal("earlier source cleanup bypassed standby custody")
			}
			verifyInterruptedStandbyExclusions(t, branch, ref, scope, at)
			verifyInterruptedStandbyObservationReceipt(t, branch, candidate, ref, scope, at)
		})
	}
}

func verifyInterruptedStandbyObservationReceipt(t *testing.T, branch *mvccStore, repo *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationStandby, at time.Time,
) {
	t.Helper()
	ctx, actor := t.Context(), scope.Replacement
	observed := change.PostgresReplicationStandbyRecoveryObservation{
		CreateRevision: scope.Create.Revision, CreatedRevision: scope.CreatedRevision, LaunchRevision: scope.LaunchRevision,
		State: change.PostgresReplicationStandbyAbsent, ObservedAt: at,
	}
	if scope.CreatedRevision > 0 {
		observed.State, observed.AccessVolumePresent = change.PostgresReplicationStandbyCreated, true
		observed.ContainerID, observed.CreatedAt = scope.Created.ContainerID, scope.Created.CreatedAt
	}
	if scope.LaunchRevision > 0 {
		observed.State, observed.EndpointID = change.PostgresReplicationStandbyRunning, strings.Repeat("a", 64)
		observed.StartedAt = scope.LaunchRecordedAt.Add(time.Second)
	}
	if scope.StartupRevision > 0 {
		exitCode := 1
		observed.State, observed.EndpointID = change.PostgresReplicationStandbyExited, ""
		observed.StartedAt, observed.FinishedAt, observed.ExitCode = scope.Startup.StartedAt, at, &exitCode
	}
	wrong := observed
	wrong.CreateRevision--
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyObservation(ctx, ref, branch.revision, actor, wrong, at); err == nil {
		t.Fatal("foreign Create revision obtained readback custody")
	}
	if observed.State == change.PostgresReplicationStandbyRunning {
		wrong = observed
		wrong.EndpointID = scope.Attached.SourceEndpointID
		if _, err := repo.PrepareInterruptedPostgresReplicationStandbyObservation(ctx, ref, branch.revision, actor, wrong, at); err == nil {
			t.Fatal("source endpoint obtained standby readback custody")
		}
	}
	if scope.StartupRevision > 0 {
		wrong = observed
		wrong.StartedAt = wrong.StartedAt.Add(time.Millisecond)
		if _, err := repo.PrepareInterruptedPostgresReplicationStandbyObservation(ctx, ref, branch.revision, actor, wrong, at); err == nil {
			t.Fatal("foreign boot time replaced the observed standby process")
		}
	}
	prepared, err := repo.PrepareInterruptedPostgresReplicationStandbyObservation(
		ctx,
		ref,
		branch.revision,
		actor,
		observed,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("standby observation did not prepare a single readback receipt: %v", err)
	}
	key := postgresReplicationStandbyRecoveryObservationKey(ref.WorkID, actor)
	if prepared.Change.Mutations[0].Key != key {
		t.Fatal("standby observation tried to modify other custody")
	}
	revision := branch.commit(t, prepared.Change)
	markFixtureFirstVersion(branch, key)
	if err := repo.confirmGrantReplay(ctx, scope.Conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err == nil {
		t.Fatal("unobserved standby scope survived the immutable readback")
	}
	late := at.Add(time.Hour)
	replay, err := repo.PrepareInterruptedPostgresReplicationStandbyObservation(
		ctx,
		ref,
		branch.revision,
		actor,
		observed,
		late,
	)
	if err != nil || replay.ReplayRevision != revision || replay.Evidence != prepared.Evidence ||
		len(replay.Change.Mutations) != 0 || !replay.Observation.Equal(observed) {
		t.Fatalf("exact lost standby observation ACK did not replay by value: %v", err)
	}
	wrong = observed
	wrong.ObservedAt = observed.ObservedAt.Add(time.Second)
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyObservation(ctx, ref, branch.revision, actor, wrong, late); err == nil {
		t.Fatal("a different readback overwrote the standby receipt")
	}
	if observed.State == change.PostgresReplicationStandbyRunning {
		verifyInterruptedStandbyStop(t, branch, ref, actor, observed, revision, late)
	} else {
		verifyInterruptedStandbyRemoval(t, branch, ref, actor, observed, revision, late)
	}
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, branch, actor)
	newer, err := repo.ReadInterruptedPostgresReplicationStandby(ctx, ref, branch.revision, actor, late)
	if err != nil || newer.RecoveryObservationRevision != 0 || newer.Create.Revision != scope.Create.Revision ||
		newer.Forward.FinishedAt != nil || branch.records[key] == nil {
		t.Fatalf("new Agent did not retain the old readback and acquire independent observation scope: %v", err)
	}
	if err := repo.confirmGrantReplay(ctx, replay.Change.Conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err == nil {
		t.Fatal("old readback retained active authority after replacement")
	}
}

func verifyInterruptedStandbyExclusions(t *testing.T, branch *mvccStore, ref AttemptRef,
	scope InterruptedPostgresReplicationStandby, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	for _, key := range []string{
		postgresReplicationProtectedSourceReceiptKey(ref.WorkID),
		postgresReplicationProtectedSourceUndoKey(ref.WorkID),
		postgresReplicationPrivatePromotionKey(ref.WorkID),
		postgresReplicationVerifiedStandbyKey(ref.WorkID),
	} {
		raced := &mvccStore{records: maps.Clone(branch.records), revision: branch.revision}
		raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: []byte("competing effect"),
		}}})
		repo, err := NewRepository(raced)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.confirmGrantReplay(ctx, scope.Conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err == nil {
			t.Fatalf("standby scope raced competing %s", key)
		}
		if _, err := repo.ReadInterruptedPostgresReplicationStandby(ctx, ref, raced.revision, scope.Replacement, at); err == nil {
			t.Fatalf("standby scope opened despite competing %s", key)
		}
	}
}
