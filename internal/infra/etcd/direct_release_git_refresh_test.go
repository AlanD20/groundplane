package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func TestGitRefreshWaitsForExactReleaseAndEveryOrigin(t *testing.T) {
	request, _, task := directPrivateOriginFixture()
	sourceRelease := ids.New(ids.KindDeployment)
	request.Intent.OriginatingTaskID = task.ID
	request.Intent.PriorServingReleaseID = sourceRelease
	request.Intent.OnFailure = release.OnFailureSwitchBack
	request.Remote.Executor.HostID = request.Configuration.Placement.HostID
	request.Remote.GitFetchTaskID = ids.New(ids.KindTask)
	task.After = []string{request.Remote.GitFetchTaskID}
	source := ingressexecution.Receipt{
		RuntimeID: strings.Repeat("a", 64), Revision: 1, Digest: "sha256:" + strings.Repeat("b", 64),
	}
	hold := publicingress.GitRefreshReservation{
		TaskID: task.ID, EnvironmentID: task.Scope.EnvironmentID, ServiceID: task.TargetID,
		SourceHostID: request.Configuration.Placement.HostID, SourceReleaseID: sourceRelease,
		Source: source, Manifest: ingressexecution.PrivateEdgeObservation{
			Generation: 1, Digest: "sha256:" + strings.Repeat("c", 64),
		}, Process: [16]byte{1},
	}
	for _, routeID := range request.PrivateOriginRouteIDs {
		key := sha256.Sum256([]byte(routeID))
		hold.Routes = append(hold.Routes, publicingress.GitRefreshRoute{
			RouteID: routeID,
			Binding: ingressexecution.PrivateEdgePublication{
				Capture: source, RouteKey: hex.EncodeToString(key[:]),
				Endpoint: netip.MustParseAddrPort(
					"10.91.0.4:443",
				), OriginName: "origin.example.test", OriginSPKI: [32]byte{1},
				Origin: ingressexecution.PrivateOriginRoute{
					Token: [32]byte{1}, Revision: 1, Host: "app.example.test", Path: "/" + routeID,
					ReleaseID: sourceRelease, ProxyDigest: strings.Repeat("d", 64),
					Workload: netip.MustParseAddrPort("10.92.0.4:8080"), Serving: true,
				},
			},
		})
	}
	request.GitRefresh = &DirectReleaseGitRefresh{EdgeHostID: ids.New(ids.KindHost), Reservation: hold}
	task.ExpectedItems = request.WorkItemCount()
	if err := request.validateGitRefresh(); err != nil || !request.matchesGitRefreshTask(task) {
		t.Fatalf("valid Git edge work rejected: %v", err)
	}
	edge := request.gitRefreshWorkItem(task)
	first := request.privateOriginWorkItem(task, 0)
	second := request.privateOriginWorkItem(task, 1)
	if edge.Validate() != nil || edge.Placement.HostID != request.GitRefresh.EdgeHostID || edge.Input != nil ||
		edge.Phase != workexecution.Waiting ||
		!slices.Equal(edge.Dependencies, []string{request.Configuration.WorkItemID, first.ID, second.ID}) {
		t.Fatalf("Git edge Work does not wait on every intended native result: %+v", edge)
	}
	if err := request.MatchGitRefreshWork(task, edge); err != nil {
		t.Fatal(err)
	}
	edge.Dependencies = edge.Dependencies[:2]
	if request.MatchGitRefreshWork(task, edge) == nil {
		t.Fatal("Git edge Work accepted a missing origin dependency")
	}
	task.After = []string{ids.New(ids.KindTask)}
	if request.matchesGitRefreshTask(task) {
		t.Fatal("Git edge Work accepted a different Fetch Task")
	}
	request.PrivateOriginRouteIDs = request.PrivateOriginRouteIDs[:1]
	if request.validateGitRefresh() == nil {
		t.Fatal("Git edge Work accepted a partial Route set")
	}
}
