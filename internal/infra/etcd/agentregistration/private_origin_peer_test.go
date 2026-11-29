package agentregistration

import (
	"net/netip"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
)

func TestPrivateOriginPeerReadyRequiresCurrentEnrolledProcess(t *testing.T) {
	ctx := t.Context()
	store := newMemoryTaskStore()
	repository := &Repository{store: store}
	host := remotehost.Host{
		ID: ids.New(ids.KindHost), Name: "destination", Generation: 1,
		Agent: &remotehost.AgentCredential{
			AgentID: ids.New(ids.KindAgent),
			Certificate: remotehost.CertificateCredential{
				Digest:    [32]byte{1},
				ExpiresAt: time.Now().UTC().Add(time.Hour),
			},
		},
	}
	binding, err := hostbindings.PrepareCreation(hostbindings.Binding{HostID: host.ID, AgentID: host.Agent.AgentID})
	if err != nil {
		t.Fatal(err)
	}
	key := remotehosts.Key(host.ID)
	encoded, err := recordcodec.Encode("remote-host", host)
	if err != nil {
		t.Fatal(err)
	}
	binding.Mutations = append(
		binding.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: encoded},
	)
	transaction, err := store.Transact(ctx, binding.Conditions, binding.Mutations)
	if err != nil || !transaction.Succeeded {
		t.Fatalf("could not prepare enrollment: %v", err)
	}
	initial, err := store.Get(ctx, key)
	if err != nil || initial.Entry == nil {
		t.Fatalf("missing enrollment fixture: %v", err)
	}
	identity := host.Identity(host.Agent.AgentID)
	auth := remotehost.Authorization{Identity: identity, HostRevision: initial.Entry.ModRevision}
	limits := workexecution.AgentConcurrency{Tasks: 1, OperationsPerTask: 1}
	operations := []workexecution.Operation{workexecution.PrivateOrigin}
	first, replacement := [16]byte{1}, [16]byte{2}
	if _, err := repository.RegisterRemoteWorkProcess(ctx, auth, first, limits, operations); err != nil {
		t.Fatal(err)
	}
	peer := storage.Peer{Enrollment: identity, Address: netip.MustParseAddrPort("10.92.0.10:29081"),
		DNSName: "origin.example.test", SPKI: [32]byte{1}}
	if err := repository.RegisterPrivateOriginPeer(ctx, auth, first, peer); err != nil {
		t.Fatal(err)
	}
	before, err := store.Get(ctx, storage.PeerKey(host.ID))
	if err != nil || before.Entry == nil {
		t.Fatalf("missing peer after registration: %v", err)
	}
	if _, err := repository.RegisterRemoteWorkProcess(ctx, auth, replacement, limits, operations); err != nil {
		t.Fatal(err)
	}
	changed := peer
	changed.SPKI[0]++
	if err := repository.RegisterPrivateOriginPeer(ctx, auth, first, changed); err == nil {
		t.Fatal("retired Agent process wrote a different public pin")
	}
	if err := repository.RegisterPrivateOriginPeer(ctx, auth, replacement, peer); err != nil {
		t.Fatal(err)
	}
	after, err := store.Get(ctx, storage.PeerKey(host.ID))
	if err != nil || after.Entry == nil || after.Entry.ModRevision != before.Entry.ModRevision {
		t.Fatalf("identical Ready rewrote peer authority: %v", err)
	}
}
