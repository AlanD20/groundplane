package publicingress

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestRemoteWithdrawalSettlesOnlyAProvenStoppedContainerWithoutRewritingStartup(t *testing.T) {
	for _, scenario := range []struct {
		name         string
		stillRunning bool
	}{
		{name: "stop completed before journal commit"},
		{name: "no exact stopped proof", stillRunning: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Chmod(root, 0o700); err != nil {
				t.Fatal(err)
			}
			config := []byte(`{"routes":[]}`)
			predecessor, err := Describe(Configuration{RuntimeID: strings.Repeat("a", 64), Revision: 4, JSON: config})
			if err != nil {
				t.Fatal(err)
			}
			candidate := Receipt{
				RuntimeID: predecessor.RuntimeID,
				Revision:  5,
				Digest:    ingressexecution.WithdrawalDigest,
			}
			store, err := New(root, &observationRuntime{t: t, expected: predecessor, loaded: config})
			if err != nil {
				t.Fatal(err)
			}
			listener := &withdrawalListener{
				t: t, runtimeID: predecessor.RuntimeID, running: true, stopRunning: scenario.stillRunning,
				stopErr: errors.New("stop response lost"),
			}
			store.listener = listener
			writeObservationFixture(t, store, config, nil, predecessor, Receipt{}, false, false)
			if _, err := store.Withdraw(t.Context(), predecessor, candidate.Revision); err == nil {
				t.Fatal("native withdrawal was not interrupted before commit")
			}
			startup := filepath.Join(root, StartupFilename)
			before, err := os.Stat(startup)
			if err != nil {
				t.Fatal(err)
			}
			observed, err := store.observeRetainedWithdrawal(t.Context(), predecessor, candidate)
			activation := readActivation(t, store)
			if scenario.stillRunning {
				if err == nil || activation.Candidate == nil || activation.Current.Receipt != predecessor {
					t.Fatalf("unproved stop changed activation: %v, %+v", err, activation)
				}
			} else if err != nil || observed != candidate || activation.Candidate != nil ||
				activation.Current.Receipt != candidate || !activation.Current.Withdraw {
				t.Fatalf("proved stop did not settle exact withdrawal: %v, %+v", err, activation)
			}
			after, err := os.Stat(startup)
			if err != nil || !os.SameFile(before, after) || listener.stopCalls != 1 || listener.startCalls != 0 {
				t.Fatalf("recovery rewrote startup or repeated a listener effect: %v, %+v", err, listener)
			}
		})
	}
}
