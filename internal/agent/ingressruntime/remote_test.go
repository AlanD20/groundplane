package ingressruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestRemoteIngressOnlyAppliesAfterFreshStartAndMatchingHostEvidence(t *testing.T) {
	for _, test := range []struct {
		name           string
		unauthorized   bool
		reconciled     bool
		recovery       bool
		stale          bool
		unsealed       bool
		verified       int
		applied        int
		observed       int
		expectedResult ingressexecution.Result
	}{
		{name: "denied Start", unauthorized: true},
		{name: "unsealed plan on remote Agent", unsealed: true},
		{name: "changed evidence", stale: true, verified: 1, expectedResult: ingressexecution.Uncertain},
		{name: "fresh Forward", verified: 1, applied: 1, expectedResult: ingressexecution.Applied},
		{name: "reconciled Forward", reconciled: true, observed: 1, expectedResult: ingressexecution.Applied},
		{name: "fresh Recovery", recovery: true, observed: 1, expectedResult: ingressexecution.Applied},
	} {
		t.Run(test.name, func(t *testing.T) {
			plan, attempt := remoteRuntimeFixture(t)
			if test.recovery {
				attempt.Direction, attempt.Number = workexecution.Recovery, 2
			}
			if test.unsealed {
				plan.Remote = nil
				seal, err := plan.SHA256()
				if err != nil {
					t.Fatal(err)
				}
				attempt.Input.SHA256 = seal
			}
			journal, err := agentworkjournal.Open(filepath.Join(t.TempDir(), "native"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := journal.Close(); err != nil {
					t.Error(err)
				}
			})
			host := &remoteTestHost{}
			exchange := &pruneTestExchange{journal: journal, rejectStart: test.unauthorized, reconcile: test.reconciled}
			verifications := 0
			executor, err := NewRemoteExecutor(journal, host, func(_ context.Context, assigned workexecution.Attempt,
				authority *ingressexecution.RemoteAuthority,
			) error {
				verifications++
				if exchange.attempt.StartedAt == nil || exchange.attempt.ID != assigned.ID || host.applied != 0 ||
					plan.Remote != authority {
					t.Fatal("remote verification did not follow authenticated Start and precede Apply")
				}
				if test.stale {
					return errors.New("fixture Host evidence changed")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := executor.Run(t.Context(), attempt, plan, exchange); (err != nil) != (test.unauthorized || test.unsealed) {
				t.Fatalf("unexpected Run error: %v", err)
			}
			if test.unsealed && exchange.attempt.ID != "" {
				t.Fatal("an ordinary ingress plan reached the remote Start path")
			}
			if verifications != test.verified || host.applied != test.applied || host.retained != test.observed ||
				host.ordinary != 0 {
				t.Fatalf("unexpected host effects: verify=%d apply=%d retained=%d unsafe=%d",
					verifications, host.applied, host.retained, host.ordinary)
			}
			if test.expectedResult != "" {
				_, result, err := ingressexecution.DecodeReport(exchange.report, attempt.Executor)
				if err != nil || result.Result != test.expectedResult {
					t.Fatalf("unexpected Report: %s, %v", result.Result, err)
				}
			}
		})
	}
}

type remoteTestHost struct {
	pruneTestHost
	applied, retained int
}

func (host *remoteTestHost) Apply(_ context.Context, plan ingressexecution.Plan) (ingressexecution.Report, error) {
	host.applied++
	return remoteTestReport(plan), nil
}

func (host *remoteTestHost) ObserveRetained(
	_ context.Context,
	plan ingressexecution.Plan,
) (ingressexecution.Report, error) {
	host.retained++
	return remoteTestReport(plan), nil
}

func remoteTestReport(plan ingressexecution.Plan) ingressexecution.Report {
	receipt := &ingressexecution.Receipt{
		RuntimeID: strings.Repeat("a", 64),
		Revision:  plan.Revision,
		Digest:    plan.Digest,
	}
	return ingressexecution.Report{Result: ingressexecution.Applied, Receipt: receipt}
}

func remoteRuntimeFixture(t *testing.T) (ingressexecution.Plan, workexecution.Attempt) {
	t.Helper()
	bind := netip.MustParseAddr("192.0.2.34")
	identity := workexecution.Identity{
		Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 4,
	}
	remote, err := ingressexecution.NewRemoteAuthority(identity.Generation, [16]byte{1},
		&agentpb.ObservePublicIngress{
			HostId: identity.HostID, AgentId: identity.AgentID, EnrollmentGeneration: 3,
			Addresses: []string{bind.String()}, PolicySha256: strings.Repeat("a", 64),
		}, &agentpb.PublicIngressObservation{})
	if err != nil {
		t.Fatal(err)
	}
	config := []byte("{}")
	sum := sha256.Sum256(config)
	plan := ingressexecution.Plan{
		HostID: identity.HostID, TaskID: ids.New(ids.KindTask), Revision: 1,
		Digest: "sha256:" + hex.EncodeToString(sum[:]), Addresses: []netip.Addr{bind}, Configuration: config,
		Remote: remote,
	}
	input, err := plan.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	return plan, workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem), TaskID: plan.TaskID,
		Number: 1, Direction: workexecution.Forward, AssignedAt: now, Deadline: now.Add(time.Minute),
		Executor: identity, Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: input},
	}
}
