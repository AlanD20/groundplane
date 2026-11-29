package agent

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/ingressruntime"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPrivateOriginReadyRequiresValidatedRemoteOptIn(t *testing.T) {
	peer := &agentpb.PrivateOriginPeer{
		Address: "10.92.0.10:29081", DnsName: "origin.example.test", Spki: make([]byte, 32),
	}
	peer.Spki[0] = 1
	want := proto.CloneOf(peer)
	executor := &ingressruntime.PrivateOriginExecutor{}
	expiry := time.Now().Add(time.Hour)
	local := &Client{}
	if err := local.ConfigurePrivateOrigin(executor, peer, expiry); err == nil {
		t.Fatal("a local Agent could opt in")
	}
	remote := &Client{remoteHostID: ids.New(ids.KindHost)}
	if err := remote.ConfigurePrivateOrigin(executor, nil, expiry); err == nil {
		t.Fatal("configured origin work with no public tuple")
	}
	noncanonical := proto.CloneOf(peer)
	noncanonical.Address = "10.92.0.10:029081"
	if err := remote.ConfigurePrivateOrigin(executor, noncanonical, expiry); err == nil {
		t.Fatal("configured origin work with a noncanonical listener")
	}
	if err := remote.ConfigurePrivateOrigin(executor, peer, expiry); err != nil {
		t.Fatal(err)
	}
	peer.Spki[0] = 2
	stream := &quiescenceStream{}
	if err := remote.sendReady(stream); err != nil {
		t.Fatal(err)
	}
	ready := stream.sent[len(stream.sent)-1].GetReady()
	if !ready.GetPrivateOriginReady() || !proto.Equal(ready.GetPrivateOriginPeer(), want) {
		t.Fatal("remote readiness did not carry its immutable configured peer tuple")
	}
	remote.privateOriginExpiry = time.Now().Add(-time.Minute)
	for _, client := range []*Client{local, remote} {
		if err := client.sendReady(stream); err != nil {
			t.Fatal(err)
		}
		ready := stream.sent[len(stream.sent)-1].GetReady()
		if ready.GetPrivateOriginReady() || ready.GetPrivateOriginPeer() != nil {
			t.Fatal("readiness advertised local or expired origin capability")
		}
	}
}
