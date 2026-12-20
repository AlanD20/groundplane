package composehelper

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestPostgresNativeReplicationStandbyStartUsesItsExactOneTimeGrant(t *testing.T) {
	tests := []struct {
		name     string
		mode     string
		starts   int
		positive bool
	}{
		{name: "lost start reply uses independent running proof", mode: "lost-start", starts: 1, positive: true},
		{name: "lost admission reply does not start", mode: "lost-admission"},
		{name: "replayed admission does not start", mode: "replayed-admission"},
		{name: "replayed created runtime does not start", mode: "replay-created"},
		{name: "replayed running runtime proves recovery", mode: "replay-running", positive: true},
		{name: "runtime started after dispatch expires", mode: "late-start"},
		{name: "promoted process fails readiness", mode: "primary", starts: 1},
		{name: "outgoing endpoint changes during probe", mode: "endpoint-changed", starts: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			now := time.Now().UTC().Add(-time.Second)
			input := PostgresReplicationStandbyInput{ContainerID: strings.Repeat("a", 64),
				ImageID: "sha256:" + strings.Repeat(
					"b",
					64,
				), NetworkID: strings.Repeat("c", 64), StandbyAddress: netip.MustParseAddr("10.55.0.3"),
				SeedReceiptRevision: 20, ProtectedAccessRevision: 21}
			input.Scope.Attempt.StartedAt, input.Scope.Attempt.Deadline = &now, now.Add(time.Minute)
			input.Seed.ManifestSHA256 = strings.Repeat("d", 64)
			admission := PostgresReplicationStandbyAdmission{Revision: 22, RecordedAt: now.Add(time.Millisecond),
				Launch: PostgresReplicationStandbyLaunch{
					ContainerID:             input.ContainerID,
					NetworkID:               input.NetworkID,
					ImageID:                 input.ImageID,
					Address:                 input.StandbyAddress,
					ManifestSHA256:          input.Seed.ManifestSHA256,
					SeedReceiptRevision:     20,
					ProtectedAccessRevision: 21,
					ObservedAt:              now,
				}}
			current := privatePostgresStandbyInspection{Status: "created"}
			boot := func(at time.Time) {
				current = privatePostgresStandbyInspection{Status: "running", Running: true, StartedAt: at,
					Endpoint: privatePostgresStandbyEndpoint{
						NetworkID:  input.NetworkID,
						EndpointID: strings.Repeat("e", 64),
						Address:    input.StandbyAddress,
					}}
			}
			starts := 0
			effects := postgresStandbyEffects{
				inspect: func(context.Context) (privatePostgresStandbyInspection, error) { return current, nil },
				confirm: func(context.Context, bool) error { return nil },
				start: func(context.Context) error {
					starts++
					boot(admission.RecordedAt.Add(time.Nanosecond))
					return errors.New("lost docker start response")
				},
				verify: func(context.Context, privatePostgresStandbyInspection) (postgres16protocol.PhysicalReplay, error) {
					if test.mode == "endpoint-changed" {
						current.Endpoint.EndpointID = strings.Repeat("f", 64)
					}
					return postgres16protocol.PhysicalReplay{InRecovery: test.mode != "primary",
						ReplayPauseState: "not paused", ReceiverStatus: "streaming"}, nil
				},
			}
			record := func(_ context.Context, requested PostgresReplicationStandbyLaunch) (PostgresReplicationStandbyAdmission, error) {
				admission.Launch, admission.RecordedAt = requested, requested.ObservedAt
				admission.Replay = test.mode == "replayed-admission"
				if test.mode == "lost-admission" {
					return PostgresReplicationStandbyAdmission{}, errors.New("lost grant")
				}
				return admission, nil
			}
			var proof PostgresReplicationStandbyObserved
			var err error
			switch test.mode {
			case "replay-created", "replay-running", "late-start":
				admission.Replay = true
				if test.mode == "replay-running" {
					boot(admission.RecordedAt.Add(time.Millisecond))
				}
				if test.mode == "late-start" {
					boot(admission.RecordedAt.Add(backingchange.PostgresReplicationStandbyDispatchWindow))
				}
				proof, err = finishPostgresReplicationStandby(t.Context(), admission, effects)
			default:
				proof, err = startPostgresReplicationStandby(t.Context(), input, effects, record)
			}
			if (err == nil) != test.positive || starts != test.starts ||
				test.positive &&
					(!proof.Replay.InRecovery || proof.Address != input.StandbyAddress || proof.ObservedAt.Before(proof.StartedAt)) {
				t.Fatalf("standby crossed admission or role evidence: starts=%d proof=%+v err=%v", starts, proof, err)
			}
		})
	}
}

func TestPostgresNativeReplicationSocketCensusAllowsOnlyItsRecordedSeedHelper(t *testing.T) {
	source, seed, stranger := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	for _, test := range []struct {
		actual  string
		allowed string
		ok      bool
	}{
		{actual: source + "\n", ok: true},
		{actual: source + "\n" + seed + "\n", allowed: seed, ok: true},
		{actual: source + "\n" + seed + "\n"},
		{actual: source + "\n" + stranger + "\n", allowed: seed},
		{actual: source + "\n" + seed + "\n" + stranger + "\n", allowed: seed},
	} {
		if got := matchesPostgresReplicationSocketUsers(test.actual, source, test.allowed); got != test.ok {
			t.Fatalf("unexpected source socket census: allowed %q got %t", test.allowed, got)
		}
	}
}

func TestPostgresNativeReplicationStandbyProofBindsSourceAndSlot(t *testing.T) {
	input, _ := replicationProofFixture(t)
	reserved := postgres16protocol.ReplicationIdentity{SystemID: "82716354", Timeline: 3, FlushLSN: "0/64"}
	for _, fault := range []string{"", "changed source", "changed slot", "candidate primary"} {
		t.Run("protocol "+fault, func(t *testing.T) {
			query := func(_ context.Context, id string, kind replicationQuery) ([]byte, error) {
				if id == input.Source.Target.ContainerID {
					switch kind {
					case replicationPrimary:
						return []byte("16.13|f|0/80\n"), nil
					case replicationIdentify:
						if fault == "changed source" {
							return []byte("82716355|3|0/80|\n"), nil
						}
						return []byte("82716354|3|0/80|\n"), nil
					case replicationSender:
						return []byte("8|7890|10.52.0.3|gp_replay|streaming\n"), nil
					}
				}
				if id == input.Candidate.Target.ContainerID {
					switch kind {
					case replicationIdentify:
						return []byte("82716354|3|0/70|\n"), nil
					case replicationReplay:
						slot, recovery := "gp_replay", "t"
						if fault == "changed slot" {
							slot = "gp_other"
						}
						if fault == "candidate primary" {
							recovery = "f"
						}
						return []byte(
							"16.13|" + recovery + "|not paused|streaming|3|0/70|0/68|10.52.0.2|5432|" + slot + "\n",
						), nil
					}
				}
				return nil, errors.New("unexpected startup query")
			}
			proof, err := readPrivatePostgresStandbyProof(t.Context(), query, input, reserved)
			if (err == nil) != (fault == "") || fault == "" && (!proof.InRecovery || proof.ReplayLSN != "0/68") {
				t.Fatalf("standby startup returned unproved lineage: %+v %v", proof, err)
			}
		})
	}
}
