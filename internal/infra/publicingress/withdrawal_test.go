package publicingress

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestListenerWithdrawalSettlesOnlyObservedExactContainerState(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		stopRunning bool
		want        string
	}{
		{name: "completed stop", want: "candidate"},
		{name: "stop failed before effect", stopRunning: true, want: "predecessor"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Chmod(root, 0o700); err != nil {
				t.Fatal(err)
			}
			configuration := []byte(`{"routes":[]}`)
			current := Configuration{RuntimeID: strings.Repeat("a", 64), Revision: 4, JSON: configuration}
			predecessor, err := Describe(current)
			if err != nil {
				t.Fatal(err)
			}
			candidate := Receipt{
				RuntimeID: predecessor.RuntimeID, Revision: predecessor.Revision + 1,
				Digest: ingressexecution.WithdrawalDigest,
			}
			runtime := &observationRuntime{t: t, expected: predecessor, loaded: configuration}
			listener := &withdrawalListener{
				t: t, runtimeID: predecessor.RuntimeID, running: true,
				stopRunning: scenario.stopRunning, stopErr: errors.New("interrupted stop"),
			}
			store, err := New(root, runtime)
			if err != nil {
				t.Fatal(err)
			}
			store.listener = listener
			writeObservationFixture(t, store, configuration, nil, predecessor, Receipt{}, false, false)

			if _, err := store.Withdraw(t.Context(), predecessor, candidate.Revision); err == nil {
				t.Fatal("interrupted listener control unexpectedly settled")
			}
			observed, err := store.ObserveWithdrawal(t.Context(), predecessor, candidate)
			if err != nil {
				t.Fatal(err)
			}
			want := candidate
			if scenario.want == "predecessor" {
				want = predecessor
			}
			if observed != want || listener.stopCalls != 1 {
				t.Fatalf("observed %v after %d stops, want %v after one stop", observed, listener.stopCalls, want)
			}
			state := readActivation(t, store)
			if state.Candidate != nil || state.Current.Receipt != want ||
				state.Current.Withdraw != (want == candidate) ||
				!strings.EqualFold(string(state.Current.JSON), string(configuration)) {
				t.Fatalf("wrong settled listener journal: %+v", state)
			}
			startup, err := os.ReadFile(filepath.Join(root, StartupFilename))
			if err != nil || string(startup) != string(configuration) {
				t.Fatalf("withdrawal changed the preserved startup configuration: %v", err)
			}
		})
	}
}

func TestStoppedListenerStartsSameContainerAndCommitsOnlyAfterReadiness(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	priorJSON := []byte(`{"routes":[]}`)
	nextJSON := []byte(`{"routes":["ready"]}`)
	runtimeID := strings.Repeat("b", 64)
	prior := Configuration{RuntimeID: runtimeID, Revision: 7, JSON: priorJSON}
	priorReceipt, err := Describe(prior)
	if err != nil {
		t.Fatal(err)
	}
	withdrawn, err := captureWithdrawal(recordedConfig{Receipt: priorReceipt, JSON: priorJSON}, 8)
	if err != nil {
		t.Fatal(err)
	}
	next := Configuration{RuntimeID: runtimeID, Revision: 9, JSON: nextJSON}
	nextReceipt, err := Describe(next)
	if err != nil {
		t.Fatal(err)
	}
	runtime := &observationRuntime{t: t, expected: nextReceipt, loaded: nextJSON}
	listener := &withdrawalListener{t: t, runtimeID: runtimeID}
	store, err := New(root, runtime)
	if err != nil {
		t.Fatal(err)
	}
	store.listener = listener
	dir, err := store.open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.commit(withdrawn); err != nil {
		dir.close()
		t.Fatal(err)
	}
	dir.close()

	receipt, err := store.Enable(t.Context(), withdrawn.Receipt, next, nil)
	if err != nil || receipt != nextReceipt || listener.startCalls != 1 || !listener.running {
		t.Fatalf("enable returned %v, %v after %d starts", receipt, err, listener.startCalls)
	}
	state := readActivation(t, store)
	if state.Candidate != nil || state.Current.Withdraw || state.Current.Receipt != nextReceipt {
		t.Fatalf("enabled listener did not commit exact ready receipt: %+v", state)
	}
}

func TestFailedListenerEnableRestoresStoppedStartupBeforeSettlement(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	priorJSON := []byte(`{"routes":[]}`)
	nextJSON := []byte(`{"routes":["not-ready"]}`)
	runtimeID := strings.Repeat("c", 64)
	priorReceipt, err := Describe(Configuration{RuntimeID: runtimeID, Revision: 10, JSON: priorJSON})
	if err != nil {
		t.Fatal(err)
	}
	withdrawn, err := captureWithdrawal(recordedConfig{Receipt: priorReceipt, JSON: priorJSON}, 11)
	if err != nil {
		t.Fatal(err)
	}
	next := Configuration{RuntimeID: runtimeID, Revision: 12, JSON: nextJSON}
	nextReceipt, err := Describe(next)
	if err != nil {
		t.Fatal(err)
	}
	runtime := &observationRuntime{
		t: t, expected: nextReceipt, loaded: nextJSON, err: errors.New("candidate is not ready"),
	}
	listener := &withdrawalListener{t: t, runtimeID: runtimeID}
	store, err := New(root, runtime)
	if err != nil {
		t.Fatal(err)
	}
	store.listener = listener
	dir, err := store.open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.commit(withdrawn); err != nil {
		dir.close()
		t.Fatal(err)
	}
	dir.close()

	if _, err := store.Enable(t.Context(), withdrawn.Receipt, next, nil); err == nil || !listener.running {
		t.Fatal("unready listener candidate unexpectedly settled or did not start")
	}
	receipt, err := store.RecoverEnable(t.Context(), withdrawn.Receipt, nextReceipt)
	if err != nil || receipt != withdrawn.Receipt || listener.running || listener.stopCalls != 1 {
		t.Fatalf(
			"recovery returned %v, %v with running=%v after %d stops",
			receipt,
			err,
			listener.running,
			listener.stopCalls,
		)
	}
	startup, err := os.ReadFile(filepath.Join(root, StartupFilename))
	if err != nil || string(startup) != string(priorJSON) {
		t.Fatalf("recovery retained rejected startup bytes: %q, %v", startup, err)
	}
	state := readActivation(t, store)
	if state.Candidate != nil || !state.Current.Withdraw || state.Current.Receipt != withdrawn.Receipt {
		t.Fatalf("failed enable did not settle the stopped predecessor: %+v", state)
	}
}

func readActivation(t *testing.T, store *Store) activation {
	t.Helper()
	dir, err := store.open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.close()
	state, err := dir.requireState()
	if err != nil {
		t.Fatal(err)
	}
	return state
}

type withdrawalListener struct {
	t                     *testing.T
	runtimeID             string
	running, stopRunning  bool
	stopErr               error
	stopCalls, startCalls int
}

func (listener *withdrawalListener) Running(_ context.Context, runtimeID string) (bool, error) {
	listener.exact(runtimeID)
	return listener.running, nil
}

func (listener *withdrawalListener) Stop(_ context.Context, runtimeID string) error {
	listener.exact(runtimeID)
	listener.stopCalls++
	listener.running = listener.stopRunning
	return listener.stopErr
}

func (listener *withdrawalListener) Start(_ context.Context, runtimeID string) error {
	listener.exact(runtimeID)
	if listener.running {
		listener.t.Fatal("start was issued for a running listener")
	}
	listener.startCalls++
	listener.running = true
	return nil
}

func (listener *withdrawalListener) exact(runtimeID string) {
	listener.t.Helper()
	if runtimeID != listener.runtimeID {
		listener.t.Fatalf("listener control targeted %q, want %q", runtimeID, listener.runtimeID)
	}
}
