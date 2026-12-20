package agentchannel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backupage "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresCatalogObservationSealsArtifactToAuthenticatedConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	registry := NewRegistry()
	executor := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 3,
	}
	session, err := registry.Open(ctx, executor.AgentID, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	key, err := backupage.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	process := [16]byte{1}
	if err := session.RecordProcessAuthentication(&agentpb.Authenticate{AgentId: executor.AgentID, ProcessGeneration: process[:],
		ChannelSchema: agentprotocol.SchemaVersion, ExecutionPlanSchema: executionplan.SchemaVersion, PostgresCatalogRecipient: key.Recipient}); err != nil {
		t.Fatal(err)
	}
	if err := session.recordWorkExecutor(executor, process); err != nil {
		t.Fatal(err)
	}
	raw := bytes.Repeat([]byte("exact private fixture artifact\n"), 15000)
	root, query, catalog := catalogObservationWithArtifact(t, executor.HostID, raw)
	released := bytes.Clone(raw)
	read := postgresCatalogReaderFunc(
		func(_ context.Context, selected workexecution.Identity, owner [16]byte, volumeRoot string,
			request executionplan.PostgresRecoveryCatalogRequest,
		) ([]byte, error) {
			if selected != executor || owner != process || volumeRoot != root || request.Target != catalog.Target {
				t.Error("catalog reader was called with substituted runtime or session authority")
			}
			return released, nil
		},
	)
	if err := registry.ConfigurePostgresRecoveryCatalogArtifacts(read); err != nil {
		t.Fatal(err)
	}
	done := observeCatalogAsync(ctx, registry, executor, process, root, query)
	command := nextServiceCommand(t, ctx, session)
	sealed := command.request.PostgresRecoveryCatalog
	if proto.Size(sealed) <= serviceobservation.MaximumEnvelopeBytes ||
		bytes.Contains(sealed.ProtectedArtifact, raw[:32]) ||
		!bytes.Equal(released, make([]byte, len(released))) ||
		serviceobservation.ValidateRequest(command.request) != nil {
		t.Fatal("the bounded protected request was not sealed or raw bytes were retained")
	}
	nextKey, err := backupage.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	if foreign, err := backupage.Decrypt(nextKey.Identity, sealed.ProtectedArtifact); err == nil || foreign != nil {
		t.Fatal("another connection could decrypt the artifact")
	}
	plaintext, err := backupage.Decrypt(key.Identity, sealed.ProtectedArtifact)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(plaintext)
	opened, err := executionplan.OpenBoundPostgresRecoveryCatalogArtifact(
		command.request.RequestId,
		sealed,
		executor,
		process,
		plaintext,
	)
	if err != nil || !bytes.Equal(opened, raw) {
		t.Fatalf("the connection did not receive its exact acknowledged bytes: %v", err)
	}
	if _, err := executionplan.OpenBoundPostgresRecoveryCatalogArtifact(ids.NewULID(), sealed, executor, process, plaintext); err == nil {
		t.Fatal("a replay under a different catalog nonce opened")
	}
	if _, err := executionplan.OpenBoundPostgresRecoveryCatalogArtifact(command.request.RequestId, sealed, executor, [16]byte{2}, plaintext); err == nil {
		t.Fatal("a replay under a different process opened")
	}
	session.acceptObservationResult(ctx, catalogResultMessage(t, command.request, catalog))
	if reply := awaitCatalogReply(t, ctx, done); reply.err != nil || reply.observation.Target != catalog.Target {
		t.Fatalf("sealed catalog exchange did not settle: %v", reply.err)
	}
}

type postgresCatalogReaderFunc func(context.Context, workexecution.Identity, [16]byte, string, executionplan.PostgresRecoveryCatalogRequest) ([]byte, error)

func (read postgresCatalogReaderFunc) OpenAcknowledgedPostgresRecoveryArtifact(
	ctx context.Context,
	selected workexecution.Identity,
	process [16]byte,
	root string,
	request executionplan.PostgresRecoveryCatalogRequest,
) ([]byte, error) {
	return read(ctx, selected, process, root, request)
}

func TestPostgresCatalogObservationAuthenticatedStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	registry, stream, agentID := nativeConnectedQueryChannel(t, ctx)
	registry.mu.Lock()
	state := registry.agents[agentID]
	executor, process := state.workExecutor, state.processAuthentication.ProcessGeneration
	registry.mu.Unlock()
	root, query, catalog := catalogObservationFixture(t, executor.HostID)
	for i := 20; i < 2500; i++ {
		catalog.Catalog.Roles = append(catalog.Catalog.Roles, postgres16protocol.RecoveryCatalogRole{
			OID: uint32(i), Name: fmt.Sprintf("unbound-readonly-role-%04d", i),
		})
	}
	stale := executor
	stale.Generation++
	if _, err := registry.ObservePostgresRecoveryCatalog(ctx, stale, process, root, query); !errors.Is(
		err,
		observationUnavailable(),
	) {
		t.Fatalf("wrong executor generation accepted: %v", err)
	}
	wrong := process
	wrong[0] ^= 0x80
	if _, err := registry.ObservePostgresRecoveryCatalog(ctx, executor, wrong, root, query); !errors.Is(
		err,
		observationUnavailable(),
	) {
		t.Fatalf("wrong Agent process accepted: %v", err)
	}
	foreignQueryRoot, foreignQuery, _ := catalogObservationFixture(t, ids.New(ids.KindHost))
	if _, err := registry.ObservePostgresRecoveryCatalog(ctx, executor, process, foreignQueryRoot, foreignQuery); err == nil {
		t.Fatal("foreign Host query accepted")
	}
	done := observeCatalogAsync(ctx, registry, executor, process, root, query)
	request := nextServiceWire(t, ctx, stream).GetObserveServices()
	if request == nil || !proto.Equal(request.PostgresRecoveryCatalog, query) || len(request.Targets) != 0 ||
		request.PublicIngress != nil {
		t.Fatalf("catalog request left its observation lane: %v", request)
	}
	staleRequest := proto.CloneOf(request)
	staleRequest.RequestId = ids.NewULID()
	stream.received <- catalogResultMessage(t, staleRequest, catalog)
	result := catalogResultMessage(t, request, catalog)
	if proto.Size(result) <= serviceobservation.MaximumEnvelopeBytes {
		t.Fatal("fixture did not exercise the separate catalog result bound")
	}
	stream.received <- result
	reply := awaitCatalogReply(t, ctx, done)
	if reply.err != nil || len(reply.observation.Catalog.Roles) != len(catalog.Catalog.Roles) ||
		reply.observation.Target != catalog.Target {
		t.Fatalf("authenticated catalog lost runtime evidence: %+v", reply.err)
	}

	for _, mode := range []string{"wrong digest", "mixed evidence", "unavailable", "over limit"} {
		done = observeCatalogAsync(ctx, registry, executor, process, root, query)
		request = nextServiceWire(t, ctx, stream).GetObserveServices()
		result = catalogResultMessage(t, request, catalog)
		payload := result.GetServiceObservationResult()
		switch mode {
		case "wrong digest":
			payload.PostgresRecoveryCatalog.RequestSha256[0] ^= 1
		case "mixed evidence":
			payload.Observations = []*agentpb.ServiceObservationRow{{ServiceId: ids.New(ids.KindService)}}
		case "unavailable":
			unavailable, err := executionplan.UnavailablePostgresRecoveryCatalogResult(request.RequestId, query)
			if err != nil {
				t.Fatal(err)
			}
			payload.PostgresRecoveryCatalog = unavailable
		case "over limit":
			payload.PostgresRecoveryCatalog.Catalog = make(
				[]byte,
				executionplan.MaximumPostgresRecoveryCatalogResultBytes+1,
			)
		}
		stream.received <- result
		reply = awaitCatalogReply(t, ctx, done)
		want := errs.KindValidationFailed
		if mode == "wrong digest" {
			want = errs.KindStateConflict
		} else if mode == "unavailable" {
			want = errs.KindRequestUnavailable
		}
		if kind, _ := errs.KindOf(reply.err); kind != want ||
			reply.observation.Target != (executionplan.PostgresRecoveryCatalogTarget{}) {
			t.Fatalf("%s returned catalog authority or wrong error: %v", mode, reply.err)
		}
	}
}

func TestPostgresCatalogObservationRejectsEnrollmentRevokedDuringRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	registry := NewRegistry()
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 3}
	session, err := registry.Open(ctx, identity.AgentID, identity.Generation)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	process := [16]byte{1}
	if err := session.RecordProcessAuthentication(&agentpb.Authenticate{
		AgentId: identity.AgentID, ProcessGeneration: process[:], ChannelSchema: agentprotocol.SchemaVersion,
		ExecutionPlanSchema: executionplan.SchemaVersion,
	}); err != nil {
		t.Fatal(err)
	}
	executor := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     identity.HostID,
		AgentID:    identity.AgentID,
		Generation: 8,
	}
	if err := session.recordWorkExecutor(executor, process); err != nil {
		t.Fatal(err)
	}
	var revoked atomic.Bool
	authorization := remotehost.Authorization{Identity: identity, HostRevision: 4}
	remote := &remoteSession{
		initial: authorization,
		authorize: func(context.Context, tls.ConnectionState) (remotehost.Authorization, error) {
			if revoked.Load() {
				return remotehost.Authorization{}, unauthenticated()
			}
			return authorization, nil
		},
	}
	registry.mu.Lock()
	session.state.remotePeer = remote
	registry.mu.Unlock()
	root, query, catalog := catalogObservationFixture(t, identity.HostID)
	done := observeCatalogAsync(ctx, registry, executor, process, root, query)
	command := nextServiceCommand(t, ctx, session)
	revoked.Store(true)
	session.acceptObservationResult(ctx, catalogResultMessage(t, command.request, catalog))
	reply := awaitCatalogReply(t, ctx, done)
	if !errors.Is(reply.err, observationUnavailable()) ||
		reply.observation.Target != (executionplan.PostgresRecoveryCatalogTarget{}) {
		t.Fatalf("revoked enrollment returned catalog authority: %v", reply.err)
	}
}

type catalogObservationReply struct {
	observation executionplan.PostgresRecoveryCatalogObservation
	err         error
}

func observeCatalogAsync(ctx context.Context, registry *Registry, executor workexecution.Identity, process [16]byte,
	root string, query *agentpb.ObservePostgresRecoveryCatalog,
) <-chan catalogObservationReply {
	done := make(chan catalogObservationReply, 1)
	go func() {
		observation, err := registry.ObservePostgresRecoveryCatalog(ctx, executor, process, root, query)
		done <- catalogObservationReply{observation: observation, err: err}
	}()
	return done
}

func awaitCatalogReply(t *testing.T, ctx context.Context, done <-chan catalogObservationReply) catalogObservationReply {
	t.Helper()
	select {
	case reply := <-done:
		return reply
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return catalogObservationReply{}
	}
}

func catalogResultMessage(
	t *testing.T,
	request *agentpb.ObserveServices,
	observation executionplan.PostgresRecoveryCatalogObservation,
) *agentpb.AgentMessage {
	t.Helper()
	reply, err := executionplan.EncodePostgresRecoveryCatalogResult(
		request.RequestId,
		request.PostgresRecoveryCatalog,
		observation,
	)
	if err != nil {
		t.Fatal(err)
	}
	return &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_ServiceObservationResult{
		ServiceObservationResult: &agentpb.ServiceObservationResult{
			RequestId:               request.RequestId,
			PostgresRecoveryCatalog: reply,
		},
	}}
}

func catalogObservationFixture(
	t *testing.T,
	hostID string,
) (string, *agentpb.ObservePostgresRecoveryCatalog, executionplan.PostgresRecoveryCatalogObservation) {
	t.Helper()
	return catalogObservationWithArtifact(t, hostID, nil)
}

func catalogObservationWithArtifact(
	t *testing.T,
	hostID string,
	artifact []byte,
) (string, *agentpb.ObservePostgresRecoveryCatalog, executionplan.PostgresRecoveryCatalogObservation) {
	t.Helper()
	const root = environmentpath.DefaultVolumeRoot
	digest := strings.Repeat("a", 64)
	project, environment := ids.New(ids.KindProject), ids.New(ids.KindEnvironment)
	path, err := environmentpath.Derive(root, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: project, EnvironmentID: environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)
	proof := backingchange.DirectPredecessor{HostID: hostID, ServingRevision: 4,
		AppliedArtifactID: ids.New(
			ids.KindConfig,
		), AppliedArtifactSHA256: digest, ConsumerNetworkID: ids.New(ids.KindNetwork),
		AuthorizedVolumeDirectory: path, Target: backingchange.FenceTarget{
			Engine: backingchange.Postgres, ContainerID: digest, ImageID: "sha256:" + digest,
			StartedAt: started, ProjectID: project, EnvironmentID: environment, ServiceID: ids.New(ids.KindService), ComposeName: "postgres",
			AppliedPlanID: ids.New(
				ids.KindPlan,
			), RenderGeneration: 1, DataVolumeID: ids.New(ids.KindVolume), DataVolumeKey: "postgres_data",
		}}
	if artifact != nil {
		sum := sha256.Sum256(artifact)
		proof.AppliedArtifactSHA256 = hex.EncodeToString(sum[:])
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(canonical)
	target := executionplan.PostgresRecoveryCatalogTarget{Predecessor: proof,
		PriorReference: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: hex.EncodeToString(sum[:])}}
	query, err := executionplan.EncodePostgresRecoveryCatalogRequest(executionplan.PostgresRecoveryCatalogRequest{
		Target: target, ReadRevision: 8, RuntimeSHA256: [32]byte{1}, IntentRevision: 6, IntentSHA256: [32]byte{2},
	}, root)
	if err != nil {
		t.Fatal(err)
	}
	return root, query, executionplan.PostgresRecoveryCatalogObservation{
		Target: target, Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		Catalog: postgres16protocol.RecoveryCatalog{
			Primary: postgres16protocol.RecoveryCatalogPrimary{
				ServerVersion:       "16.13",
				SystemID:            "7516445958384335921",
				PostmasterStartedAt: started,
			},
			Databases: []postgres16protocol.RecoveryCatalogDatabase{
				{
					OID:         5,
					Name:        "postgres",
					Owner:       10,
					AllowsLogin: true,
					ACL:         []postgres16protocol.RecoveryCatalogGrant{},
				},
			},
			Roles:       []postgres16protocol.RecoveryCatalogRole{{OID: 10, Name: "postgres", Login: true}},
			Memberships: []postgres16protocol.RecoveryCatalogMembership{},
		},
	}
}
