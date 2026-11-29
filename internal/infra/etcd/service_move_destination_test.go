package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/core/serviceports"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMoveRuntimePromotionRetainsExactIncumbent(t *testing.T) {
	store := &releaseRenderInputTestStore{newMemoryTaskStore()}
	ctx := t.Context()
	destination := moveDestinationFixture(t)
	move := &destination.Reservation
	incumbent := moveDestinationFixture(t).Runtime
	move.SourceHostID, move.SourceReleaseID = incumbent.Source.Executor.HostID, incumbent.Runtime.ReleaseID
	incumbent.EnvironmentID, incumbent.Runtime.ServiceID = move.EnvironmentID, move.ServiceID
	config := &runtimeconfiguration.Reference{ID: ids.New(ids.KindConfig), EnvironmentID: move.EnvironmentID,
		Generation: 1, SHA256: strings.Repeat("a", 64)}
	destination.Runtime.Configuration, incumbent.Configuration = config, config
	sourceBytes, err := releases.EncodeReleaseRecord("service-acknowledged-runtime", incumbent)
	if err != nil {
		t.Fatal(err)
	}
	canonical := serviceruntimerecord.Key(move.ServiceID)
	sourceRevision, err := store.Put(ctx, canonical, sourceBytes)
	if err != nil {
		t.Fatal(err)
	}
	destination.SourceRuntimeRevision = sourceRevision
	readyRevision, err := store.Put(ctx, MoveDestinationKey(move.TaskID), []byte("ready"))
	if err != nil {
		t.Fatal(err)
	}
	ready := keyvalue.Versioned[MoveDestination]{
		Record:       destination,
		Revision:     readyRevision,
		ReadRevision: readyRevision,
	}
	source := keyvalue.Versioned[serviceruntimerecord.Record]{
		Record:       incumbent,
		Revision:     sourceRevision,
		ReadRevision: readyRevision,
	}
	change, err := prepareMoveRuntimePromotion(ready, source)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := store.Transact(ctx, change.Conditions, change.Mutations)
	if err != nil || !result.Succeeded {
		t.Fatalf("Move runtime transaction did not settle: %+v/%v", result, err)
	}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{
		Keys: []string{canonical, MoveSourceRuntimeKey(move.TaskID)}, Revision: result.Revision,
	})
	if err != nil || read.Values[0] == nil || read.Values[1] == nil ||
		string(read.Values[1].Value) != string(sourceBytes) {
		t.Fatalf("Move lost the exact incumbent cleanup artifact: %v", err)
	}
	installed, err := releases.DecodeReleaseRecord[serviceruntimerecord.Record](
		read.Values[0].Value,
		"service-acknowledged-runtime",
	)
	if err != nil || installed.Runtime.ReleaseID != destination.Runtime.Runtime.ReleaseID {
		t.Fatalf("Move did not publish the acknowledged destination: %v", err)
	}
	ledger := &ReleaseLedger{store: store}
	if retained, err := ledger.LoadMoveSourceRuntime(ctx, *move, result.Revision); err != nil ||
		retained.Record.Source.Executor.HostID != move.SourceHostID || retained.Record.Runtime.ReleaseID != move.SourceReleaseID {
		t.Fatalf("cleanup could not read the retained incumbent: %v", err)
	}
	if replay, err := store.Transact(ctx, change.Conditions, change.Mutations); err != nil || replay.Succeeded {
		t.Fatalf("stale promotion overwrote runtime after its transaction: %+v/%v", replay, err)
	}
}

func TestMoveDestinationReadinessLeavesServingRuntimeUntouched(t *testing.T) {
	store := &releaseRenderInputTestStore{newMemoryTaskStore()}
	ledger := &ReleaseLedger{store: store}
	destination := moveDestinationFixture(t)
	ctx := t.Context()
	sourceKey := serviceruntimerecord.Key(destination.Reservation.ServiceID)
	revision, err := store.Put(ctx, sourceKey, []byte("incumbent"))
	if err != nil {
		t.Fatal(err)
	}
	destination.SourceRuntimeRevision = revision
	edge := ids.New(ids.KindHost)
	edgeRevision, err := store.Put(ctx, publicingress.Key(edge), []byte("reserved ingress"))
	if err != nil {
		t.Fatal(err)
	}
	stale := destination
	stale.SourceRuntimeRevision++
	foreign := destination
	foreign.Runtime.Source.Executor.HostID = ids.New(ids.KindHost)
	if _, err := prepareMoveDestination(foreign, edge, edgeRevision, nil); err == nil {
		t.Fatal("foreign Agent acquired destination authority")
	}
	for _, candidate := range []MoveDestination{stale, destination, destination} {
		change, err := prepareMoveDestination(candidate, edge, edgeRevision, nil)
		if err != nil {
			t.Fatal(err)
		}
		result, err := store.Transact(ctx, change.Conditions, change.Mutations)
		wantsCommit := revision == destination.SourceRuntimeRevision && candidate.SourceRuntimeRevision == revision
		if err != nil || result.Succeeded != wantsCommit {
			t.Fatalf("readiness transaction committed=%t, wanted %t: %v", result.Succeeded, wantsCommit, err)
		}
		if result.Succeeded {
			revision = result.Revision
		}
	}
	stored, err := ledger.LoadMoveDestination(ctx, destination.Reservation, revision)
	if err != nil || stored.Record.Runtime.Runtime.ReleaseID != destination.Runtime.Runtime.ReleaseID ||
		stored.Record.SourceRuntimeRevision != destination.SourceRuntimeRevision {
		t.Fatalf("destination readiness did not survive readback: %v", err)
	}
	source, err := store.Get(ctx, sourceKey)
	if err != nil || source.Entry == nil || source.Entry.ModRevision != destination.SourceRuntimeRevision ||
		string(source.Entry.Value) != "incumbent" {
		t.Fatalf("readiness changed the incumbent: %v", err)
	}
}

func moveDestinationFixture(t *testing.T) MoveDestination {
	t.Helper()
	input := portlessReleaseRenderInput(domain.StrategyRecreate)
	input.PriorArtifactID = ids.New(ids.KindConfig)
	input.PriorWorkload = releaseTestPriorWorkload("registry.example/worker:previous")
	input.PriorProxyGeneration = 1
	input.ProxyImplementation = serviceproxy.Caddy
	input.ProxyPorts = []domain.ProxyPort{{Port: 8080, Protocol: serviceports.TCP}}
	input = withNativeRenderPredecessor(t, input)
	artifact := new(agentpb.ComposeArtifact)
	if err := proto.Unmarshal(input.PriorRuntime.CurrentArtifact, artifact); err != nil {
		t.Fatal(err)
	}
	artifact.CanonicalYaml = []byte("services: {}\n")
	digest := sha256.Sum256(artifact.CanonicalYaml)
	artifact.YamlSha256 = digest[:]
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1600000000, 0).UTC()
	move := publicingress.MoveReservation{TaskID: ids.New(ids.KindTask), EnvironmentID: input.EnvironmentID,
		ServiceID: input.ServiceID, SourceHostID: ids.New(ids.KindHost), DestinationHostID: ids.New(ids.KindHost),
		SourceReleaseID: ids.New(ids.KindDeployment), Process: [16]byte{1}, Source: ingressexecution.Receipt{
			RuntimeID: strings.Repeat("a", 64), Revision: 1, Digest: "sha256:" + strings.Repeat("b", 64),
		}, Manifest: ingressexecution.PrivateEdgeObservation{Generation: 1, Digest: "sha256:" + strings.Repeat("c", 64)}}
	attempt := ids.New(ids.KindAttempt)
	evidence := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	proxyDigest, err := hex.DecodeString(input.PriorProxyDigest)
	if err != nil {
		t.Fatal(err)
	}
	return MoveDestination{Reservation: move, PublicationID: "01ARZ3NDEKTSV4RRFFQ69G5FAV",
		OperationID: ids.New(ids.KindOperation), SourceProjection: 1, ServingProof: evidence,
		Runtime: serviceruntimerecord.Record{EnvironmentID: input.EnvironmentID,
			Runtime: executionplan.CandidateRuntime{
				ServiceID:         input.ServiceID,
				Target:            "singleton",
				CurrentArtifact:   encoded,
				ReleaseID:         artifact.Services[0].ExpectedLabels[0].Value,
				ProxyGeneration:   1,
				ProxyConfigSHA256: proxyDigest,
			},
			Source: serviceruntimerecord.Acknowledgement{TaskID: move.TaskID, WorkItemID: ids.New(ids.KindWorkItem),
				AttemptID: attempt, Executor: workexecution.Identity{Executor: workexecution.Agent,
					HostID: move.DestinationHostID, AgentID: ids.New(ids.KindAgent), Generation: 1},
				Input: evidence, Checkpoint: workexecution.Checkpoint{AttemptID: attempt, Sequence: 1,
					StageID: ids.New(ids.KindStep), Evidence: evidence, RecordedAt: now},
				RenderGeneration: 1, AcknowledgedAt: now}}}
}
