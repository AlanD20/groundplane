package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backupage "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresCatalogAgentOnlyOpensArtifactForCurrentConnectionAndNonce(t *testing.T) {
	raw := []byte("exact current applied Compose bytes")
	request, approved, _ := newAgentCatalogObservationFixtureWithArtifact(t, raw)
	executor := workexecution.Identity{Executor: workexecution.Agent, HostID: approved.Target.Predecessor.HostID,
		AgentID: ids.New(ids.KindAgent), Generation: 3}
	process := [16]byte{1}
	probe := postgresCatalogObserver{runner: runner.NewFake()}
	auth := &agentpb.Authenticate{}
	current, err := probe.openConnection(auth)
	if err != nil {
		t.Fatal(err)
	}
	current = current.bind(executor, process)
	plaintext, err := executionplan.BindPostgresRecoveryCatalogArtifact(
		request.RequestId,
		request.PostgresRecoveryCatalog,
		executor,
		process,
		raw,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(plaintext)
	query := request.PostgresRecoveryCatalog
	query.ProtectedArtifact, err = backupage.Encrypt(auth.PostgresCatalogRecipient, plaintext)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := current.openArtifact(t.Context(), request, approved)
	defer clear(artifact)
	if err != nil || !bytes.Equal(artifact, raw) {
		t.Fatalf("the authenticated stream did not open its artifact: %v", err)
	}
	nextAuth := &agentpb.Authenticate{}
	reconnected, err := probe.openConnection(nextAuth)
	if err != nil {
		t.Fatal(err)
	}
	if nextAuth.PostgresCatalogRecipient == auth.PostgresCatalogRecipient {
		t.Fatal("reconnect reused a prior connection recipient")
	}
	if _, err := reconnected.bind(executor, process).openArtifact(t.Context(), request, approved); err == nil {
		t.Fatal("reconnected process accepted prior-connection ciphertext")
	}
	replayed := proto.CloneOf(request)
	replayed.RequestId = ids.NewULID()
	if _, err := current.openArtifact(t.Context(), replayed, approved); err == nil {
		t.Fatal("stream accepted the same ciphertext under a replacement request nonce")
	}
}

func TestPostgresCatalogAgentWithoutProtectedSourceReturnsUnavailable(t *testing.T) {
	request, approved, root := newAgentCatalogObservationFixture(t)
	fallback := serviceObserverFunc(
		func(context.Context, *agentpb.ObserveServices) (*agentpb.ServiceObservationResult, error) {
			t.Error("catalog query passed to the generic workload observer")
			return nil, errors.New("unexpected fallback")
		},
	)
	observer := hostServiceObserver{hostID: approved.Target.Predecessor.HostID, volumeRoot: root, service: fallback}
	verifyAgentCatalogUnavailable(t, observer, request)
}

func TestPostgresCatalogAgentRejectsMixedReadTarget(t *testing.T) {
	request, approved, root := newAgentCatalogObservationFixture(t)
	request.Targets = serviceReadRequest().Targets
	observer := hostServiceObserver{hostID: approved.Target.Predecessor.HostID, volumeRoot: root}
	session := newObservationSession(observer)
	defer session.Close()
	if reply, err := session.start(t.Context(), request); err == nil || reply != nil {
		t.Fatal("mixed catalog and workload query entered the observation lane")
	}
}

func TestPostgresCatalogAgentVerifiesHostAndExactProtectedSource(t *testing.T) {
	for _, mode := range []string{"foreign host", "foreign storage root", "artifact changed", "read failed"} {
		t.Run(mode, func(t *testing.T) {
			request, approved, root := newAgentCatalogObservationFixture(t)
			artifact := []byte("private applied runtime content")
			if mode == "artifact changed" {
				var err error
				artifact, err = (proto.MarshalOptions{Deterministic: true}).Marshal(&agentpb.ComposeArtifact{
					ArtifactId: ids.New(ids.KindConfig), CanonicalYaml: artifact,
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			readCalls := 0
			reader := catalogArtifactReaderFunc(
				func(_ context.Context, selected executionplan.PostgresRecoveryCatalogRequest) ([]byte, error) {
					readCalls++
					if selected != approved {
						t.Error("the reader did not receive the exact protected authority")
					}
					if mode == "read failed" {
						return artifact, errors.New("private connector diagnostic")
					}
					return artifact, nil
				},
			)
			client := &Client{}
			if err := client.SetPostgresRecoveryCatalogObserver(reader, catalogObserverRunnerFunc(
				func(context.Context, runner.RunCmdOpts) (runner.Result, error) {
					t.Error("unverified artifact reached the Docker runner")
					return runner.Result{}, errors.New("unexpected Docker runtime")
				},
			)); err != nil {
				t.Fatal(err)
			}
			host := approved.Target.Predecessor.HostID
			if mode == "foreign host" {
				host = ids.New(ids.KindHost)
			}
			if mode == "foreign storage root" {
				root = "/other/storage"
			}
			observer := hostServiceObserver{postgresCatalog: client.postgresCatalog, hostID: host, volumeRoot: root}
			verifyAgentCatalogUnavailable(t, observer, request)
			if mode == "foreign host" || mode == "foreign storage root" {
				if readCalls != 0 {
					t.Fatal("foreign authority accessed private artifact reader")
				}
			} else if readCalls != 1 || !bytes.Equal(artifact, make([]byte, len(artifact))) {
				t.Fatal("protected artifact was retained after the read failed")
			}
		})
	}
}

func verifyAgentCatalogUnavailable(t *testing.T, observer hostServiceObserver, request *agentpb.ObserveServices) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	session := newObservationSession(observer)
	defer session.Close()
	if reply, err := session.start(ctx, request); err != nil || reply != nil {
		t.Fatalf("catalog request not dispatched: %v %v", reply, err)
	}
	select {
	case reply := <-session.outputs:
		if err := serviceobservation.ValidateResult(request, reply); err != nil {
			t.Fatal(err)
		}
		_, err := executionplan.OpenPostgresRecoveryCatalogResult(
			request.RequestId,
			request.PostgresRecoveryCatalog,
			reply.GetPostgresRecoveryCatalog(),
		)
		if kind, _ := errs.KindOf(err); kind != errs.KindRequestUnavailable {
			t.Fatalf("catalog result should convey only unavailability: %v", err)
		}
		encoded, err := proto.Marshal(reply)
		if err != nil || bytes.Contains(encoded, []byte("private ")) {
			t.Fatalf("catalog unavailable result contained protected inputs: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

type catalogArtifactReaderFunc func(context.Context, executionplan.PostgresRecoveryCatalogRequest) ([]byte, error)

func (read catalogArtifactReaderFunc) OpenAcknowledgedPostgresRecoveryArtifact(ctx context.Context,
	request executionplan.PostgresRecoveryCatalogRequest,
) ([]byte, error) {
	return read(ctx, request)
}

type catalogObserverRunnerFunc func(context.Context, runner.RunCmdOpts) (runner.Result, error)

func (run catalogObserverRunnerFunc) Run(ctx context.Context, opts runner.RunCmdOpts) (runner.Result, error) {
	return run(ctx, opts)
}

func (run catalogObserverRunnerFunc) Stream(
	ctx context.Context,
	opts runner.RunCmdOpts,
	_ func(bool, string),
) (runner.Result, error) {
	return run(ctx, opts)
}

func newAgentCatalogObservationFixture(
	t *testing.T,
) (*agentpb.ObserveServices, executionplan.PostgresRecoveryCatalogRequest, string) {
	t.Helper()
	return newAgentCatalogObservationFixtureWithArtifact(t, nil)
}

func newAgentCatalogObservationFixtureWithArtifact(
	t *testing.T,
	artifact []byte,
) (*agentpb.ObserveServices, executionplan.PostgresRecoveryCatalogRequest, string) {
	t.Helper()
	const root = environmentpath.DefaultVolumeRoot
	digest := strings.Repeat("a", 64)
	proof := backingchange.DirectPredecessor{
		HostID: ids.New(ids.KindHost), ServingRevision: 4, AppliedArtifactID: ids.New(ids.KindConfig),
		AppliedArtifactSHA256: digest, ConsumerNetworkID: ids.New(ids.KindNetwork),
		Target: backingchange.FenceTarget{
			Engine: backingchange.Postgres, ContainerID: digest, ImageID: "sha256:" + digest,
			StartedAt: time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC), ProjectID: ids.New(ids.KindProject),
			EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService), ComposeName: "postgres",
			AppliedPlanID: ids.New(
				ids.KindPlan,
			), RenderGeneration: 1, DataVolumeID: ids.New(ids.KindVolume), DataVolumeKey: "postgres_data",
		}}
	if artifact != nil {
		digest := sha256.Sum256(artifact)
		proof.AppliedArtifactSHA256 = hex.EncodeToString(digest[:])
	}
	path, err := environmentpath.Derive(root, environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
		ProjectID: proof.Target.ProjectID, EnvironmentID: proof.Target.EnvironmentID})
	if err != nil {
		t.Fatal(err)
	}
	proof.AuthorizedVolumeDirectory = path
	raw, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		t.Fatal(err)
	}
	digestBytes := sha256.Sum256(canonical)
	request := executionplan.PostgresRecoveryCatalogRequest{
		Target: executionplan.PostgresRecoveryCatalogTarget{Predecessor: proof,
			PriorReference: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: hex.EncodeToString(digestBytes[:])}},
		ReadRevision: 8, RuntimeSHA256: [32]byte{1}, IntentRevision: 6, IntentSHA256: [32]byte{2},
	}
	wire, err := executionplan.EncodePostgresRecoveryCatalogRequest(request, root)
	if err != nil {
		t.Fatal(err)
	}
	return &agentpb.ObserveServices{RequestId: ids.NewULID(), PostgresRecoveryCatalog: wire}, request, root
}
