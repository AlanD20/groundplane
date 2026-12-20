package backingfence

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestMySQLOriginalFenceAdmitsBeforeEachMutationAndReplaysReadOnly(t *testing.T) {
	fixture := newMySQLOriginalFenceFixture(t)
	fixture.stopErr = errors.New("stop acknowledgement lost")
	got, err := fixture.fence(t.Context())
	if err != nil || got.ContainerID != fixture.input.Prior.Target.ContainerID || got.Storage != fixture.storage ||
		got.EngineShutdownSHA256 == ([32]byte{}) || !got.FinishedAt.Equal(fixture.observed.FinishedAt) {
		t.Fatalf("clean shutdown readback did not settle the admitted action: %v", err)
	}
	if fixture.updates != 1 || fixture.stops != 1 || len(fixture.actions) != 2 {
		t.Fatal("original received unintended mutations")
	}
	replayed, err := fixture.fence(t.Context())
	if err != nil || replayed != got || fixture.updates != 1 || fixture.stops != 1 || fixture.admissions != 2 {
		t.Fatalf("replay did not preserve the exact proof without mutating: %v", err)
	}
}

func TestMySQLOriginalFenceNeverRepeatsAnAmbiguousShutdown(t *testing.T) {
	fixture := newMySQLOriginalFenceFixture(t)
	fixture.stopErr = errors.New("Docker timed out")
	fixture.applyStop = false
	if _, err := fixture.fence(t.Context()); err == nil || fixture.stops != 1 {
		t.Fatal("an unresolved original shutdown was acknowledged as proven")
	}
	if _, err := fixture.fence(t.Context()); err == nil || fixture.stops != 1 || fixture.updates != 1 ||
		fixture.admissions != 2 {
		t.Fatal("ambiguity repeated the first admitted action")
	}
	fixture.observeGracefulShutdown(t.Context())
	if _, err := fixture.fence(t.Context()); err != nil || fixture.stops != 1 || fixture.admissions != 2 {
		t.Fatalf("failed to reconcile the original admitted SIGTERM: %v", err)
	}
}

func TestMySQLOriginalFenceFailsClosedOnChangedAuthority(t *testing.T) {
	for _, trial := range []struct {
		name        string
		change      func(*mysqlOriginalFenceFixture)
		wantUpdates int
		wantStops   int
	}{
		{"unavailable native lookup", func(f *mysqlOriginalFenceFixture) {
			f.lookupErr = errors.New("Controller session disconnected")
		}, 0, 0},
		{"unreadable engine log", func(f *mysqlOriginalFenceFixture) { f.raw = "partial log" }, 0, 0},
		{"unadmitted earlier exit", func(f *mysqlOriginalFenceFixture) { f.observeGracefulShutdown(context.Background()) }, 0, 0},
		{"storage drift before stop", func(f *mysqlOriginalFenceFixture) {
			f.afterAdmit = func(a backingchange.MySQLFenceAction) {
				if a == backingchange.MySQLFenceRequestShutdown {
					f.storage.Inode++
				}
			}
		}, 1, 0},
		{"rotated log after stop admission", func(f *mysqlOriginalFenceFixture) {
			f.afterAdmit = func(a backingchange.MySQLFenceAction) {
				if a == backingchange.MySQLFenceRequestShutdown {
					f.raw = "rotated\n"
				}
			}
		}, 1, 0},
		{"clean engine marker absent", func(f *mysqlOriginalFenceFixture) { f.shutdownLine = "unexpected stop\n" }, 1, 1},
		{"dormant candidate changed before restart update", func(f *mysqlOriginalFenceFixture) {
			f.afterAdmit = func(a backingchange.MySQLFenceAction) {
				if a == backingchange.MySQLFenceDisableRestart {
					f.verifyErr = errors.New("the dormant candidate changed")
				}
			}
		}, 0, 0},
	} {
		t.Run(trial.name, func(t *testing.T) {
			fixture := newMySQLOriginalFenceFixture(t)
			trial.change(fixture)
			if _, err := fixture.fence(t.Context()); err == nil {
				t.Fatal("uncertain original became eligible for MySQL cutover")
			}
			if fixture.updates != trial.wantUpdates || fixture.stops != trial.wantStops {
				t.Fatalf(
					"unexpected writes under changed authority: updates %d shutdown requests %d",
					fixture.updates,
					fixture.stops,
				)
			}
		})
	}
}

type mysqlOriginalFenceFixture struct {
	t                  *testing.T
	input              MySQLOriginalFence
	observed           Observation
	storage            backingchange.MySQLFenceStorage
	actions            map[backingchange.MySQLFenceAction]RecordedMySQLFenceAction
	afterAdmit         func(backingchange.MySQLFenceAction)
	stopErr, verifyErr error
	lookupErr          error
	raw, shutdownLine  string
	applyStop          bool
	updates, stops     int
	admissions         int
}

func newMySQLOriginalFenceFixture(t *testing.T) *mysqlOriginalFenceFixture {
	t.Helper()
	_, engine, _ := fixture(t, MySQL)
	target := engine.target
	granted := target.StartedAt.Add(time.Minute)
	return &mysqlOriginalFenceFixture{
		t: t,
		input: MySQLOriginalFence{Prior: backingchange.DirectPredecessor{Target: target, ServingRevision: 10},
			GrantRevision: 12, GrantedAt: granted},
		observed: Observation{ContainerID: target.ContainerID, StartedAt: target.StartedAt, Status: Running},
		storage: backingchange.MySQLFenceStorage{
			Device:     5,
			Inode:      11,
			ServerUUID: "11111111-2222-3333-4444-555555555555",
		},
		actions: make(
			map[backingchange.MySQLFenceAction]RecordedMySQLFenceAction,
		),
		applyStop: true,
		raw:       "original process engine log\n",
		shutdownLine: granted.Add(time.Second).Format(time.RFC3339Nano) +
			" 0 [System] [MY-010910] [Server] /usr/sbin/mysqld: Shutdown complete (mysqld 8.4.13)  MySQL Community Server - GPL.\n",
	}
}

func (fixture *mysqlOriginalFenceFixture) fence(ctx context.Context) (backingchange.MySQLFencePresent, error) {
	return fenceMySQLOriginal(
		ctx,
		fixture.input,
		MySQLFenceAuthority{Lookup: fixture.lookup, Admit: fixture.admit},
		mySQLOriginalFenceRuntime{
			inspect:        fixture.inspect,
			readLog:        fixture.readLog,
			disableRestart: fixture.disable,
			stop:           fixture.stop,
		},
		func(context.Context) error { return fixture.verifyErr },
	)
}

func (fixture *mysqlOriginalFenceFixture) inspect(
	context.Context,
) (Observation, backingchange.MySQLFenceStorage, error) {
	return fixture.observed, fixture.storage, nil
}

func (fixture *mysqlOriginalFenceFixture) readLog(context.Context) ([]byte, error) {
	return []byte(fixture.raw), nil
}

func (fixture *mysqlOriginalFenceFixture) lookup(_ context.Context, action backingchange.MySQLFenceAction,
	_ backingchange.MySQLFenceStorage,
) (*RecordedMySQLFenceAction, error) {
	saved, ok := fixture.actions[action]
	if !ok {
		return nil, fixture.lookupErr
	}
	return &saved, nil
}

func (fixture *mysqlOriginalFenceFixture) admit(_ context.Context, request backingchange.MySQLFenceActionRequest) (
	RecordedMySQLFenceAction, bool, error,
) {
	fixture.admissions++
	if retained, ok := fixture.actions[request.Action]; ok {
		return retained, false, nil
	}
	recorded := RecordedMySQLFenceAction{
		Request:  request,
		Revision: fixture.input.GrantRevision + int64(len(fixture.actions)) + 1,
	}
	fixture.actions[request.Action] = recorded
	if fixture.afterAdmit != nil {
		fixture.afterAdmit(request.Action)
	}
	return recorded, true, nil
}

func (fixture *mysqlOriginalFenceFixture) disable(context.Context) error {
	if fixture.actions[backingchange.MySQLFenceDisableRestart].Revision <= fixture.input.GrantRevision {
		fixture.t.Fatal("restart was changed without durable action admission")
	}
	fixture.updates++
	fixture.observed.RestartDisabled = true
	return nil
}

func (fixture *mysqlOriginalFenceFixture) stop(ctx context.Context) error {
	saved := fixture.actions[backingchange.MySQLFenceRequestShutdown]
	if saved.Revision <= fixture.input.GrantRevision || !saved.Request.EngineLogPrefix.Valid() ||
		!fixture.observed.RestartDisabled {
		fixture.t.Fatal("original was stopped without the ordered durable admissions and log baseline")
	}
	fixture.stops++
	if fixture.applyStop {
		fixture.observeGracefulShutdown(ctx)
	}
	return fixture.stopErr
}

func (fixture *mysqlOriginalFenceFixture) observeGracefulShutdown(context.Context) {
	fixture.raw += fixture.shutdownLine
	fixture.observed.Status = Exited
	fixture.observed.FinishedAt = fixture.input.GrantedAt.Add(2 * time.Second)
}

func TestMySQLOriginalShutdownProofRejectsStaleAndDuplicateEngineRecords(t *testing.T) {
	fixture := newMySQLOriginalFenceFixture(t)
	prefix, err := mySQLOriginalLogPrefix([]byte(fixture.raw))
	if err != nil {
		t.Fatal(err)
	}
	fixture.observed.RestartDisabled = true
	fixture.observeGracefulShutdown(t.Context())
	for _, bad := range []string{
		fixture.raw + fixture.shutdownLine,
		strings.Replace(fixture.raw, "8.4.13", "8.0.44", 1),
		strings.Replace(fixture.raw, fixture.input.GrantedAt.Add(time.Second).Format(time.RFC3339Nano),
			fixture.input.GrantedAt.Add(-time.Second).Format(time.RFC3339Nano), 1),
		strings.TrimSuffix(fixture.raw, "\n"),
	} {
		if _, err := mySQLOriginalShutdownProof([]byte(bad), prefix, fixture.input.GrantedAt, fixture.observed); err == nil {
			t.Fatal("accepted a foreign, stale, or partial engine shutdown record")
		}
	}
}
