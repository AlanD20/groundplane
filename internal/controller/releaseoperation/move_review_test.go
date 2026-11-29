package releaseoperation

import (
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/core"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	ingressrecords "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func TestMoveReviewUsesExactFetchReferenceForDockerFamiliarImage(t *testing.T) {
	digestA, digestB := strings.Repeat("a", 64), strings.Repeat("b", 64)
	for _, test := range []struct {
		name      string
		requested string
		want      string
	}{
		{"initial digest", "python@sha256:" + digestA, "docker.io/library/python@sha256:" + digestA},
		{"changed digest", "python@sha256:" + digestB, "docker.io/library/python@sha256:" + digestB},
		{"mutable tag", "python:3.13", ""},
		{"invalid digest", "python@sha256:bad", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			workload := domain.WorkloadSeal{RequestedReference: test.requested, ReplicaCount: 1,
				LocalImageID: "sha256:" + strings.Repeat("c", 64)}
			got, err := moveWorkloadReference(workload)
			if got != test.want || (err != nil) != (test.want == "") {
				t.Fatalf("moveWorkloadReference(%q) = %q, %v, want %q", test.requested, got, err, test.want)
			}
		})
	}
}

func TestMoveReviewRequiresExactServingRoute(t *testing.T) {
	const environmentID = "environment"
	const releaseID = "release"
	const proxyDigest = "digest"
	active := ingressrecords.Receipt{RuntimeID: "edge", Revision: 9, Digest: "configuration"}
	route := core.Route{ID: "route", Host: "example.test", Path: "/", TargetPort: 8080}
	binding := ingressexecution.PrivateEdgePublication{
		Capture: ingressexecution.Receipt(active),
		Origin: ingressexecution.PrivateOriginRoute{
			Host: route.Host, Path: "/*", ReleaseID: releaseID, ProxyDigest: proxyDigest,
			Workload: netip.MustParseAddrPort("192.0.2.1:8080"), Serving: true,
		},
	}
	edge := ingressrecords.State{
		Active: &active,
		Applied: &ingressrecords.Publication{
			Desired: ingressrecords.Desired{RouteIDs: []string{route.ID}},
			Claims:  []ingressrecords.Claim{{Hostname: route.Host, EnvironmentID: environmentID}},
			PrivateEdge: &ingressexecution.PrivateEdgeUpdate{
				Manifest: ingressexecution.PrivateEdgeManifest{
					Publications: []ingressexecution.PrivateEdgePublication{binding},
				},
			},
		},
	}
	if !currentMoveSourceRoute(edge, environmentID, releaseID, proxyDigest, route) {
		t.Fatal("the active release binding should qualify for review")
	}
	t.Run("stale receipt", func(t *testing.T) {
		stale := edge
		stale.Applied = edge.Applied.Clone()
		stale.Applied.PrivateEdge.Manifest.Publications[0].Capture.Revision--
		if currentMoveSourceRoute(stale, environmentID, releaseID, proxyDigest, route) {
			t.Fatal("a retained predecessor receipt should not qualify for review")
		}
	})
	t.Run("another route owner", func(t *testing.T) {
		if currentMoveSourceRoute(edge, "other", releaseID, proxyDigest, route) {
			t.Fatal("another Environment's binding should not qualify for review")
		}
	})
	t.Run("changed runtime", func(t *testing.T) {
		if currentMoveSourceRoute(edge, environmentID, releaseID, "other", route) {
			t.Fatal("a changed proxy runtime should not qualify for review")
		}
	})
}
