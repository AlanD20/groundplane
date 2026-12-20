package backingchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationRuntimeInputReopensOnlyItsPublishedWorkCandidate(t *testing.T) {
	var expected *agentpb.BackingInstanceRuntime
	store, repository, ref, now := nativeCutoverFixtureWithPublication(
		t,
		func(_ time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			prior := testInput("b")
			plan.Operation, plan.Mode, plan.Maintenance, plan.EndpointEpoch = change.ChangeRuntime, change.Direct, true, 0
			plan.RecoveryPoint, plan.RestoreArtifact, plan.PriorAbsence, plan.PriorRuntime = "", nil, nil, &prior
			expected = directPostgresReplicationRuntimeInputFixture(*plan)
			encoded, candidate, err := executionplan.CaptureBackingInstanceRuntime(
				ids.New(ids.KindPlan),
				*plan,
				expected,
			)
			if err != nil {
				t.Fatal(err)
			}
			plan.CandidateInput = candidate
			return func(_ workexecution.Task, item workexecution.Item) (workqueue.Change, error) {
				other := slices.Clone(encoded)
				other[len(other)-1] ^= 1
				if _, err := PreparePostgresReplicationRuntimeInput(item, *plan, other, nil, workexecution.Input{}); err == nil {
					t.Fatal("approved Work accepted different candidate bytes")
				}
				return PreparePostgresReplicationRuntimeInput(item, *plan, encoded, nil, workexecution.Input{})
			}
		},
	)
	ctx := context.Background()
	key := postgresReplicationRuntimeInputKey(ref.WorkID)
	publication := store.revision
	markFixtureFirstVersion(store, key)
	read := func() []keyvalue.Condition {
		t.Helper()
		runtime, guards, err := repository.ReadPostgresReplicationRuntimeInput(ctx, ref, store.revision)
		if err != nil || !proto.Equal(runtime, expected) ||
			!slices.Contains(guards, keyvalue.Condition{Key: key, ModRevision: publication}) ||
			!slices.Contains(guards, keyvalue.Condition{Key: managedEndpointAuthorityKey(ref.WorkID)}) {
			t.Fatalf("approved runtime did not reopen with the original publication guards: %+v %v", guards, err)
		}
		return guards
	}
	read()
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, grant.Change)
	guards := read()
	original := store.at(key, publication)
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: key, Value: original.Value,
	}}})
	markFixtureFirstVersion(store, key)
	if _, _, err := repository.ReadPostgresReplicationRuntimeInput(ctx, ref, store.revision); err == nil {
		t.Fatal("rewritten row reopened at another revision despite identical bytes")
	}
	if err := keyvalue.CheckExactConditions(ctx, store, guards, store.revision); err == nil {
		t.Fatal("stale runtime guard would allow a later effect")
	}
}

func directPostgresReplicationRuntimeInputFixture(plan change.Plan) *agentpb.BackingInstanceRuntime {
	digest := func(b byte) []byte { return []byte(strings.Repeat(string(b), 32)) }
	repository := "docker.io/library/postgres"
	image := repository + "@sha256:" + hex.EncodeToString(digest(2))
	socket := postgres16protocol.SocketVolume{EnvironmentID: plan.Environment, ServiceID: plan.Service}
	volume := "gp_vol_" + strings.ToLower(plan.CandidateVolume)
	body := []byte(fmt.Sprintf(`services:
  serving-db:
    image: %s
    restart: "no"
    volumes:
      - {type: volume, source: data, target: /var/lib/postgresql/data}
      - {type: volume, source: gp-postgres-socket, target: /var/run/postgresql, volume: {nocopy: true}}
volumes:
  data: {name: %s, driver: local}
  gp-postgres-socket:
    name: %s
    driver: local
    labels:
      com.groundplane.managed: "true"
      com.groundplane.kind: postgres-backup-socket
      com.groundplane.environment-id: %s
      com.groundplane.service-id: %s
`, image, volume, socket.DockerName(), plan.Environment, plan.Service))
	bodyDigest := sha256.Sum256(body)
	return &agentpb.BackingInstanceRuntime{
		RenderGeneration: 2, ImageReference: repository + ":16.13-alpine@sha256:" + hex.EncodeToString(digest(2)),
		LocalImageIdSha256: digest(3),
		Compose: &agentpb.ComposeArtifact{
			ArtifactId: ids.New(ids.KindConfig), OwnerId: plan.Environment, ProjectName: socket.ProjectName(),
			OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, AuthorizedVolumeDir: "/var/lib/groundplane/vol/backing/" + plan.BackingProject + "/" + plan.Environment,
			CanonicalYaml: body, YamlSha256: bodyDigest[:],
			Services: []*agentpb.ComposeService{
				{ServiceId: plan.Service, ComposeName: "serving-db", ExpectedReplicas: 1,
					PostgresToolsImage: "fixture.example/postgres-tools@sha256:" + hex.EncodeToString(digest(4)),
					ImageReference:     image, ImageRepository: repository, ImageSelectedTag: "16.13-alpine",
					ImageIndexDigest: digest(1), ImageChildDigest: digest(2), ImageConfigDigest: digest(3),
					ImageOs: "linux", ImageArchitecture: "amd64",
					ExpectedLabels: []*agentpb.LabelPair{
						{Key: "com.groundplane.environment-id", Value: plan.Environment},
						{Key: "com.groundplane.image-child-digest", Value: "sha256:" + hex.EncodeToString(digest(2))},
						{Key: "com.groundplane.image-config-digest", Value: "sha256:" + hex.EncodeToString(digest(3))},
						{Key: "com.groundplane.image-index-digest", Value: "sha256:" + hex.EncodeToString(digest(1))},
						{Key: "com.groundplane.image-platform", Value: "linux/amd64"},
						{
							Key:   "com.groundplane.kind",
							Value: "service",
						}, {Key: "com.groundplane.managed", Value: "true"},
						{
							Key:   "com.groundplane.plan-id",
							Value: plan.ID,
						}, {Key: "com.groundplane.project-id", Value: plan.BackingProject},
						{
							Key:   "com.groundplane.render-generation",
							Value: "2",
						}, {Key: "com.groundplane.service-id", Value: plan.Service},
					}},
			},
			Volumes: []*agentpb.ComposeVolume{{VolumeId: plan.CandidateVolume, ComposeName: "data", DockerName: volume,
				ExpectedLabels: []*agentpb.LabelPair{
					{
						Key:   "com.groundplane.environment-id",
						Value: plan.Environment,
					}, {Key: "com.groundplane.kind", Value: "volume"},
					{
						Key:   "com.groundplane.managed",
						Value: "true",
					}, {Key: "com.groundplane.project-id", Value: plan.BackingProject},
				}}},
		},
	}
}
