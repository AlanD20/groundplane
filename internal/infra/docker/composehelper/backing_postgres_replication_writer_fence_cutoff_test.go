package composehelper

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestInterruptedPostgresWriterFenceCutoffRequiresStableDrainedWriter(t *testing.T) {
	cases := []struct {
		name          string
		stillRunning  int
		writerAfter   bool
		walBehind     bool
		replacedAfter bool
		want          bool
	}{
		{name: "capture and reattest the cutoff", want: true},
		{name: "prior signal session before WAL", stillRunning: 1},
		{name: "prior signal session after WAL", stillRunning: 2},
		{name: "local writer after WAL", writerAfter: true},
		{name: "WAL falls below durable replacement floor", walBehind: true},
		{name: "primary timeline changes after WAL", replacedAfter: true},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			pair, isolation := replicationProofFixture(t)
			accepted := backingchange.PostgresReplicationWriterFenceRecoveryObservation{
				FenceRevision: 10, GrantRevision: 11, IsolationRevision: 12, DrainGrantRevision: 13,
				State: backingchange.PostgresReplicationWriterIsolated, Source: pair.SourceFloor,
				NoLocalWriters: true, NoPreparedTransactions: true, NoLogicalWriters: true, ObservedAt: time.Now().UTC(),
			}
			accepted.Source.FlushLSN = "0/62"
			reads, checked := 0, 0
			reobserve := func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
				reads++
				current := accepted
				current.ObservedAt = current.ObservedAt.Add(time.Duration(reads) * time.Second)
				if reads == 2 {
					current.NoLocalWriters = !tt.writerAfter
					current.Source.FlushLSN = "0/67"
					if tt.replacedAfter {
						current.Source.Timeline++
					}
				}
				return current, nil
			}
			confirmDrainExited := func(context.Context) error {
				checked++
				if checked == tt.stillRunning {
					return invalidReplicationProbe()
				}
				return nil
			}
			query := func(_ context.Context, id string, kind replicationQuery) ([]byte, error) {
				if id != pair.Source.Target.ContainerID || reads != 1 || checked != 1 {
					t.Fatalf("WAL queried outside source attestation: id=%q reads=%d checked=%d", id, reads, checked)
				}
				switch kind {
				case replicationPrimary:
					return []byte("16.13 (Alpine)|f|0/64\n"), nil
				case replicationIdentify:
					if tt.walBehind {
						return []byte("82716354|3|0/61|\n"), nil
					}
					return []byte("82716354|3|0/64|\n"), nil
				default:
					return nil, fmt.Errorf("unexpected query %v", kind)
				}
			}
			cutoff, err := readInterruptedPostgresReplicationCutoff(
				t.Context(),
				pair,
				accepted,
				isolation,
				reobserve,
				confirmDrainExited,
				query,
			)
			if (err == nil) != tt.want {
				t.Fatalf("unexpected capture: %+v %v", cutoff, err)
			}
			if !tt.want {
				return
			}
			source, err := backingchange.OpenPostgresReplicationCutoff(pair.Plan, *pair.Cutover.Pending, isolation,
				cutoff.Reference, cutoff.Proof, accepted.Source)
			if err != nil || source.Identity.FlushLSN != "0/64" || reads != 2 || checked != 2 ||
				!cutoff.ObservedAt.Equal(accepted.ObservedAt.Add(2*time.Second)) {
				t.Fatalf(
					"cutoff was not pinned to the original WAL read: source=%+v reads=%d checked=%d err=%v",
					source,
					reads,
					checked,
					err,
				)
			}
		})
	}
}
