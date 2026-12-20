package agentchannel

import (
	"bytes"
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backupage "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresAdoptionObservationBindsProtectedRequestAndActor(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	registry := NewRegistry()
	actor := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 3,
	}
	session, err := registry.Open(ctx, actor.AgentID, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	key, err := backupage.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	process := [16]byte{1}
	if err := session.RecordProcessAuthentication(&agentpb.Authenticate{AgentId: actor.AgentID, ProcessGeneration: process[:],
		ChannelSchema: agentprotocol.SchemaVersion, ExecutionPlanSchema: executionplan.SchemaVersion, PostgresCatalogRecipient: key.Recipient}); err != nil {
		t.Fatal(err)
	}
	if err := session.recordWorkExecutor(actor, process); err != nil {
		t.Fatal(err)
	}
	raw := []byte("protected applied PostgreSQL artifact")
	root, request, catalog := catalogObservationWithArtifact(t, actor.HostID, raw)
	request.ManagedAdoptionConsumerSubnet = "172.20.0.0/24"
	subnet := netip.MustParsePrefix(request.ManagedAdoptionConsumerSubnet)
	prior := catalog.Target.Predecessor
	proof := executionplan.ManagedPostgresAdoptionPreflight{PriorReference: catalog.Target.PriorReference, Actor: actor,
		ContainerID: prior.Target.ContainerID, ImageID: prior.Target.ImageID, StartedAt: prior.Target.StartedAt,
		Storage: catalog.Storage, VolumeID: prior.Target.DataVolumeID, VolumeKey: prior.Target.DataVolumeKey,
		ConsumerNetworkID: prior.ConsumerNetworkID, ConsumerDockerID: strings.Repeat("c", 64), ConsumerEndpointID: strings.Repeat("d", 64),
		StableAlias: backingendpoint.New(prior.Target.ServiceID), ConsumerIP: netip.MustParseAddr("172.20.0.7"),
		ConsumerSubnet: subnet, Primary: catalog.Catalog.Primary, ObservedAt: time.Now().UTC()}
	if err := registry.ConfigurePostgresRecoveryCatalogArtifacts(postgresCatalogReaderFunc(
		func(_ context.Context, selected workexecution.Identity, owner [16]byte, volumeRoot string,
			query executionplan.PostgresRecoveryCatalogRequest,
		) ([]byte, error) {
			if selected != actor || owner != process || volumeRoot != root || query.Target != catalog.Target ||
				query.ManagedAdoptionConsumerSubnet != subnet {
				t.Error("adoption artifact was opened under substituted authority")
			}
			return bytes.Clone(raw), nil
		})); err != nil {
		t.Fatal(err)
	}
	type reply struct {
		proof executionplan.ManagedPostgresAdoptionPreflight
		err   error
	}
	done := make(chan reply, 1)
	go func() {
		observed, err := registry.ObserveManagedPostgresAdoption(ctx, actor, process, root, request)
		done <- reply{observed, err}
	}()
	command := nextServiceCommand(t, ctx, session)
	sealed := command.request.GetPostgresRecoveryCatalog()
	plaintext, err := backupage.Decrypt(key.Identity, sealed.GetProtectedArtifact())
	if err != nil {
		t.Fatal(err)
	}
	defer clear(plaintext)
	opened, err := executionplan.OpenBoundPostgresRecoveryCatalogArtifact(
		command.request.RequestId,
		sealed,
		actor,
		process,
		plaintext,
	)
	if err != nil || !bytes.Equal(opened, raw) {
		t.Fatalf("adoption artifact was not bound to the exact observation: %v", err)
	}
	changed := proto.CloneOf(sealed)
	changed.ManagedAdoptionConsumerSubnet = "172.21.0.0/24"
	if _, err := executionplan.OpenBoundPostgresRecoveryCatalogArtifact(command.request.RequestId, changed, actor, process, plaintext); err == nil {
		t.Fatal("changing the reviewed subnet reopened the protected artifact")
	}
	encoded, err := executionplan.EncodeManagedPostgresAdoptionResult(command.request.RequestId, sealed, proof)
	if err != nil {
		t.Fatal(err)
	}
	foreign := actor
	foreign.Generation++
	if _, err := executionplan.OpenManagedPostgresAdoptionResult(command.request.RequestId, sealed, encoded, foreign); err == nil {
		t.Fatal("another Agent generation accepted the observation")
	}
	if _, err := executionplan.EncodePostgresRecoveryCatalogResult(command.request.RequestId, sealed, catalog); err == nil {
		t.Fatal("a full catalog was accepted as adoption evidence")
	}
	session.acceptObservationResult(ctx, &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_ServiceObservationResult{
		ServiceObservationResult: &agentpb.ServiceObservationResult{
			RequestId:               command.request.RequestId,
			PostgresRecoveryCatalog: encoded,
		},
	}})
	select {
	case observed := <-done:
		if observed.err != nil || observed.proof != proof {
			t.Fatalf("the exact authenticated observation did not settle: %v", observed.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
