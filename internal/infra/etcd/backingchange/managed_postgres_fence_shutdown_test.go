package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestManagedPostgresFenceShutdownWindowRequiresAtomicTakeoverAdmission(t *testing.T) {
	grantedAt := time.Now().UTC()
	deadline := grantedAt.Add(time.Minute)
	attempt := workexecution.Attempt{StartedAt: &grantedAt, Deadline: deadline}
	original := change.FenceTarget{RestartPolicy: change.RestartPolicy{Name: "unless-stopped"}}
	ref := AttemptRef{WorkID: ids.New(ids.KindWorkItem), Executor: workexecution.Identity{Executor: workexecution.Agent,
		HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1}}
	newAgent := workexecution.Identity{Executor: workexecution.Agent,
		HostID: ref.Executor.HostID, AgentID: ids.New(ids.KindAgent), Generation: 2}
	disableAt := grantedAt.Add(time.Second)
	actions := postgresFenceActions{DisabledRevision: 11, DisabledAt: disableAt}
	key := managedPostgresFenceShutdownKey(ref.WorkID)
	if end, takeover, err := openManagedPostgresFenceShutdown(attempt, ref, grantedAt, original, actions, nil, key, 11); err != nil ||
		takeover != nil ||
		!end.IsZero() {
		t.Fatalf("unused shutdown did not open only for preflight: %v", err)
	}
	observedAt := deadline.Add(time.Second)
	shutdownAt := observedAt.Add(time.Second)
	expiresAt := shutdownAt.Add(executionplan.ManagedPostgresFenceShutdownWindow)
	actions.ShutdownAt, actions.ShutdownRevision = shutdownAt, 12
	admission := managedPostgresFenceShutdown{
		Attempt:         ref,
		Replacement:     newAgent,
		DisableRevision: actions.DisabledRevision,
		DisableAt:       disableAt,
		ObservedAt:      observedAt,
		AdmittedAt:      shutdownAt,
		ExpiresAt:       expiresAt,
	}
	try := func(value managedPostgresFenceShutdown, modRevision int64) error {
		raw, err := encode(managedPostgresFenceShutdownKind, value)
		if err != nil {
			t.Fatal(err)
		}
		row := &keyvalue.KeyValue{Key: key, ModRevision: modRevision, Version: 1, Value: raw}
		end, decoded, err := openManagedPostgresFenceShutdown(attempt, ref, grantedAt, original, actions, row, key, 20)
		if err == nil && (!end.Equal(expiresAt) || decoded.Replacement != newAgent) {
			t.Fatalf("wrong replacement window: %v, %+v", end, decoded)
		}
		return err
	}
	if err := try(admission, actions.ShutdownRevision); err != nil {
		t.Fatalf("valid bounded takeover was rejected: %v", err)
	}
	if err := try(admission, actions.ShutdownRevision-1); err == nil {
		t.Fatal("takeover without the atomic shutdown revision was accepted")
	}
	changed := admission
	changed.ExpiresAt = changed.ExpiresAt.Add(time.Nanosecond)
	if err := try(changed, actions.ShutdownRevision); err == nil {
		t.Fatal("arbitrarily extended shutdown window was accepted")
	}
	if _, _, err := openManagedPostgresFenceShutdown(attempt, ref, grantedAt, original, actions, nil, key, 20); err == nil {
		t.Fatal("post-deadline shutdown without replacement admission was accepted")
	}
}
