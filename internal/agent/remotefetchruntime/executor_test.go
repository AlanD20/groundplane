package remotefetchruntime

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestReconciledFetchOnlyObservesPinnedImage(t *testing.T) {
	attempt, plan := remoteImageAttempt(t, "ghcr.io/owner/app")
	host := &testHost{}
	journal := &testJournal{}
	executor, err := New(journal, host, nil)
	if err != nil {
		t.Fatal(err)
	}
	exchange := &testExchange{reconcile: true}
	if err := executor.Run(context.Background(), attempt, plan, exchange); err != nil {
		t.Fatal(err)
	}
	if host.fetches != 0 || host.observations != 1 || exchange.local != plan.ConfigDigest || !journal.settled {
		t.Fatalf("reconciled result did not preserve the read-only boundary: host=%+v local=%s", host, exchange.local)
	}
}

// RUN-13 and IMG-01: a managed image cannot enter the public path, or start on
// an Agent that lacks provisioned registry transport. Reconciliation observes
// the exact image without repeating the pull.
func TestManagedGitFetchRequiresProvisionedRuntimeAndSealedInput(t *testing.T) {
	const repository = imagefetch.RegistryAuthority +
		"/gitdelivery/svc_01arz3ndektsv4rrffq69g5fav/op_01arz3ndektsv4rrffq69g5faw"
	for _, test := range []struct {
		name      string
		provision bool
		public    bool
		invalid   bool
		reconcile bool
		wantPull  int
		wantRead  int
	}{
		{name: "public path refuses managed image", provision: true, public: true},
		{name: "unprovisioned Agent"},
		{name: "wrong sealed input", provision: true, invalid: true},
		{name: "fresh managed pull", provision: true, wantPull: 1},
		{name: "reconciliation observes", provision: true, reconcile: true, wantRead: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			attempt, plan := remoteImageAttempt(t, repository)
			if test.invalid {
				attempt.Input.SHA256 = strings.Repeat("c", 64)
			}
			host, managed := &testHost{}, &testManagedGitHost{}
			var private ManagedGitHost
			if test.provision {
				private = managed
			}
			journal := &testJournal{}
			executor, err := New(journal, host, private)
			if err != nil {
				t.Fatal(err)
			}
			if executor.ManagedGitReady() != test.provision {
				t.Fatal("managed readiness does not match provisioned runtime")
			}
			run := executor.RunManagedGit
			if test.public {
				run = executor.Run
			}
			exchange := &testExchange{reconcile: test.reconcile}
			err = run(context.Background(), attempt, plan, exchange)
			allowed := test.wantPull+test.wantRead > 0
			if (err == nil) != allowed || exchange.started != allowed || journal.settled != allowed ||
				allowed && exchange.local != plan.ConfigDigest {
				t.Fatalf("unexpected managed execution or settlement: error=%v started=%t", err, exchange.started)
			}
			if managed.fetches != test.wantPull || managed.observations != test.wantRead ||
				host.fetches != 0 || host.observations != 0 {
				t.Fatalf("incorrect host effects: managed=%+v public=%+v", managed, host)
			}
		})
	}
}

func remoteImageAttempt(t *testing.T, repository string) (workexecution.Attempt, imagefetch.Plan) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	plan := imagefetch.Plan{
		Repository: repository, ManifestDigest: "sha256:" + strings.Repeat("a", 64),
		ConfigDigest: "sha256:" + strings.Repeat("b", 64), Architecture: "amd64",
	}
	plan.Requested = plan.Reference()
	_, digest, err := imagefetch.Encode(plan)
	if err != nil {
		t.Fatal(err)
	}
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
		Number: 1, AssignedAt: now, Deadline: now.Add(time.Minute), Direction: workexecution.Forward,
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1,
		},
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest},
	}
	return attempt, plan
}

type testHost struct{ fetches, observations int }

func (host *testHost) FetchPublicImage(_ context.Context, plan imagefetch.Plan) (string, error) {
	host.fetches++
	return plan.ConfigDigest, nil
}

func (host *testHost) ObservePublicImage(_ context.Context, plan imagefetch.Plan) (string, error) {
	host.observations++
	return plan.ConfigDigest, nil
}

type testManagedGitHost struct{ fetches, observations int }

func (host *testManagedGitHost) FetchManagedGitImage(_ context.Context, plan imagefetch.Plan) (string, error) {
	host.fetches++
	return plan.ConfigDigest, nil
}

func (host *testManagedGitHost) ObserveManagedGitImage(_ context.Context, plan imagefetch.Plan) (string, error) {
	host.observations++
	return plan.ConfigDigest, nil
}

type testJournal struct{ settled bool }

func (*testJournal) BeginRemoteImage(context.Context, workexecution.Attempt) (bool, *string, error) {
	return true, nil, nil
}

func (journal *testJournal) SettleTerminalDelivery(context.Context, string) error {
	journal.settled = true
	return nil
}

type testExchange struct {
	local     string
	reconcile bool
	started   bool
}

func (exchange *testExchange) StartAttempt(
	_ context.Context,
	attempt workexecution.Attempt,
) (*agentpb.WorkStartAck, error) {
	exchange.started = true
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

func (exchange *testExchange) ReportRemoteImage(_ context.Context, request *agentpb.RemoteImageResultRequest) error {
	exchange.local = request.LocalImageId
	return nil
}
