package publicingressoperator

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
)

func TestGitRefreshOriginRequiresExactSettledPublicationResult(t *testing.T) {
	at := time.Now().UTC()
	task := workexecution.Task{ID: ids.New(ids.KindTask), CreatedAt: at}
	host, release := ids.New(ids.KindHost), ids.New(ids.KindDeployment)
	item := workexecution.Item{
		ID: ids.New(ids.KindWorkItem), TaskID: task.ID, Operation: workexecution.PrivateOrigin, TargetID: host,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		Claims:    []workexecution.Claim{{HostID: host, ScopeID: host}},
		Phase:     workexecution.Ready, Cleanup: workexecution.CleanupNone, CreatedAt: at, UpdatedAt: at,
		Deadline: at.Add(time.Minute),
	}
	added := ingressexecution.PrivateOriginRoute{
		Token: [32]byte{2}, Revision: 2, Host: "app.example.com", Path: "/*", ReleaseID: release,
		ProxyDigest: strings.Repeat("b", 64), Workload: netip.MustParseAddrPort("10.42.0.4:8080"), Serving: true,
	}
	plan := privateorigin.Plan{
		WorkItemID: item.ID,
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: host, AgentID: ids.New(ids.KindAgent), Generation: 1,
		},
		Capture: ingressexecution.PrivateOriginPlan{
			HostID: host, TaskID: task.ID, EnvironmentID: ids.New(ids.KindEnvironment),
			ServiceID: ids.New(ids.KindService), ReleaseID: release, PreviousRuntimeID: strings.Repeat("c", 64),
			Previous: ingressexecution.PrivateEdgeObservation{
				Generation: 1,
				Digest:     "sha256:" + strings.Repeat("d", 64),
			},
			Manifest: ingressexecution.PrivateOriginManifest{
				Generation: 2,
				Routes:     []ingressexecution.PrivateOriginRoute{added},
			},
			Added: added, OriginAddress: netip.MustParseAddrPort("10.42.0.8:29081"), OriginName: "origin.example.com",
			OriginSPKI: [32]byte{1},
		},
	}
	sha, err := plan.Capture.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	item.Input = &workexecution.Input{
		ID: ids.DeriveAt(ids.KindPlan, task.CreatedAt, item.ID, string(workexecution.PrivateOrigin)), SHA256: sha,
	}
	item, attempt, err := workexecution.Assign(
		item, plan.Executor, ids.New(ids.KindAttempt), workexecution.Forward, at, item.Deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	item, attempt, err = workexecution.Start(item, attempt, at)
	if err != nil {
		t.Fatal(err)
	}
	observation, err := plan.Capture.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := ingressexecution.PrivateOriginResultReference(attempt, ingressexecution.PrivateOriginReport{
		Result: ingressexecution.Applied, Observation: &observation, RuntimeID: plan.Capture.PreviousRuntimeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	item, attempt, err = workexecution.Finish(item, attempt, workexecution.Completion{
		Evidence: evidence, Outcome: workexecution.Succeeded, EffectsSettled: true,
	}, at)
	if err != nil {
		t.Fatal(err)
	}
	if !exactGitRefreshOriginResult(task, item, plan, attempt) {
		t.Fatal("exact settled private origin result was refused")
	}
	unrelated := *item.Result
	unrelated.SHA256 = strings.Repeat("e", 64)
	item.Result, attempt.Result = &unrelated, &unrelated
	if exactGitRefreshOriginResult(task, item, plan, attempt) {
		t.Fatal("matching attempt and Work references were accepted without exact applied evidence")
	}
}
