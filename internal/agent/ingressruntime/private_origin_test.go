package ingressruntime

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestPrivateOriginExecutionRequiresStartAndRecoversReadOnly(t *testing.T) {
	now := time.Now().UTC()
	route := ingressexecution.PrivateOriginRoute{
		Token: [32]byte{1}, Revision: 1, Host: "app.example.test", Path: "/*",
		ReleaseID: ids.New(ids.KindDeployment), ProxyDigest: strings.Repeat("a", 64),
		Workload: netip.MustParseAddrPort("10.12.0.2:8080"), Serving: true,
	}
	plan := ingressexecution.PrivateOriginPlan{
		HostID: ids.New(
			ids.KindHost,
		),
		TaskID:        ids.New(ids.KindTask),
		EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID:     ids.New(ids.KindService),
		ReleaseID:     route.ReleaseID,
		Manifest: ingressexecution.PrivateOriginManifest{
			Generation: 1,
			Routes:     []ingressexecution.PrivateOriginRoute{route},
		},
		OriginAddress: netip.MustParseAddrPort(
			"10.12.1.2:29081",
		),
		OriginName: "host.example.test",
		OriginSPKI: [32]byte{2},
		Added:      route,
	}
	digest, err := plan.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	staged, err := plan.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	applied := ingressexecution.PrivateOriginReport{Result: ingressexecution.Applied,
		Observation: &staged, RuntimeID: strings.Repeat("c", 64)}
	unchanged := ingressexecution.PrivateOriginReport{
		Result:      ingressexecution.Restored,
		Observation: &plan.Previous,
	}
	for _, scenario := range []struct {
		name                             string
		reconcile, rejected, interrupted bool
		direction                        workexecution.Direction
		applies, observations            int
		want                             ingressexecution.Result
	}{
		{name: "fresh Start", direction: workexecution.Forward, applies: 1, want: ingressexecution.Applied},
		{name: "denied Start", direction: workexecution.Forward, rejected: true},
		{name: "reconciled", direction: workexecution.Forward, reconcile: true, observations: 1, want: ingressexecution.Restored},
		{name: "interrupted write", direction: workexecution.Forward, interrupted: true, applies: 1, observations: 1, want: ingressexecution.Restored},
		{name: "recovery", direction: workexecution.Recovery, observations: 1, want: ingressexecution.Restored},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			attempt := workexecution.Attempt{
				ID: ids.New(
					ids.KindAttempt,
				),
				TaskID:     plan.TaskID,
				WorkItemID: ids.New(ids.KindWorkItem),
				Number:     1,
				AssignedAt: now,
				Deadline:   now.Add(time.Minute),
				Direction:  scenario.direction,
				Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: plan.HostID,
					AgentID: ids.New(ids.KindAgent), Generation: 1},
				Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest},
			}
			host := &privateOriginTestHost{
				applied:     applied,
				observed:    unchanged,
				interrupted: scenario.interrupted,
			}
			journal := &privateOriginTestJournal{}
			exchange := &privateOriginTestExchange{
				identity:  attempt.Executor,
				reconcile: scenario.reconcile,
				rejected:  scenario.rejected,
			}
			executor, err := NewPrivateOriginExecutor(journal, host)
			if err != nil {
				t.Fatal(err)
			}
			err = executor.Run(t.Context(), attempt, plan, exchange)
			if (err != nil) != scenario.rejected || journal.begun == scenario.rejected ||
				journal.settled == scenario.rejected || exchange.result != scenario.want ||
				host.applies != scenario.applies || host.observations != scenario.observations {
				t.Fatalf("unexpected origin execution: %v, result %s, applied=%d observed=%d", err,
					exchange.result, host.applies, host.observations)
			}
		})
	}
}

type privateOriginTestHost struct {
	applied, observed     ingressexecution.PrivateOriginReport
	applies, observations int
	interrupted           bool
}

func (host *privateOriginTestHost) Apply(
	context.Context,
	ingressexecution.PrivateOriginPlan,
) (ingressexecution.PrivateOriginReport, error) {
	host.applies++
	if host.interrupted {
		return ingressexecution.PrivateOriginReport{}, errors.New("fixture write interrupted")
	}
	return host.applied, nil
}

func (host *privateOriginTestHost) Observe(
	context.Context,
	ingressexecution.PrivateOriginPlan,
) (ingressexecution.PrivateOriginReport, error) {
	host.observations++
	return host.observed, nil
}

type privateOriginTestJournal struct{ begun, settled bool }

func (journal *privateOriginTestJournal) BeginPrivateOrigin(
	context.Context,
	workexecution.Attempt,
) (bool, *ingressexecution.PrivateOriginReport, error) {
	journal.begun = true
	return true, nil, nil
}

func (journal *privateOriginTestJournal) SettleTerminalDelivery(context.Context, string) error {
	journal.settled = true
	return nil
}

type privateOriginTestExchange struct {
	identity            workexecution.Identity
	result              ingressexecution.Result
	reconcile, rejected bool
}

func (exchange *privateOriginTestExchange) StartAttempt(
	_ context.Context,
	attempt workexecution.Attempt,
) (*agentpb.WorkStartAck, error) {
	if exchange.rejected {
		return nil, errors.New("fixture Start denied")
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.WorkStartAck{
		Attempt:   identity,
		StartedAt: timestamppb.New(attempt.AssignedAt),
		Reconcile: exchange.reconcile,
	}, nil
}

func (exchange *privateOriginTestExchange) ReportPrivateOrigin(
	_ context.Context,
	request *agentpb.PrivateOriginResultRequest,
) error {
	_, report, err := ingressexecution.DecodePrivateOriginReport(request, exchange.identity)
	exchange.result = report.Result
	return err
}
