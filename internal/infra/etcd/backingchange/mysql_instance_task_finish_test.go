package backingchange

import (
	"crypto/sha256"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLInstanceTaskFinishRequiresExactCoCommittedBlueprintAndHistory(t *testing.T) {
	env, taskID, workID := ids.New(ids.KindEnvironment), ids.New(ids.KindTask), ids.New(ids.KindWorkItem)
	ref := AttemptRef{TaskID: taskID, WorkID: workID, AttemptID: ids.New(ids.KindAttempt)}
	const settled, current = 42, 57
	fence, serving := testInput("f"), testInput("a")
	progress := change.Cutover{Receipts: make([]change.Receipt, 6)}
	progress.Receipts[1].Proof, progress.Receipts[5].Proof = fence, serving
	loaded := snapshot{view: workqueue.ResumeView{Attempt: workqueue.AttemptSnapshot{Revision: settled},
		Work: workqueue.View{
			ReadRevision: current,
		}}, state: storedState{Plan: change.Plan{Environment: env}, Cutover: progress}}
	inputs := InstanceInputs{PriorRuntime: []byte("sealed predecessor generation")}
	blueprint := []byte("services: {}\n")
	digest := sha256.Sum256(blueprint)
	runtime := &agentpb.BackingInstanceRuntime{RenderGeneration: 3, Compose: &agentpb.ComposeArtifact{
		ArtifactId: ids.New(
			ids.KindConfig,
		), OwnerId: env, OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT,
		AuthorizedVolumeDir: "/var/lib/groundplane", CanonicalYaml: blueprint, YamlSha256: digest[:],
	}}
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.Compose)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(
		environmentprojection.EnvironmentComposeProjection{
			EnvironmentID: env, RevisionID: taskID, RenderGeneration: runtime.RenderGeneration, ComposeArtifact: artifact, NormalizedCompose: blueprint,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	seal, err := blueprints.EncodeEnvironmentBlueprintSeal(blueprints.EnvironmentBlueprintSeal{EnvironmentID: env,
		RevisionID: taskID, RenderGeneration: runtime.RenderGeneration, SourceKind: blueprints.EnvironmentBlueprintSourceMutation,
		ProjectionSchema: blueprints.EnvironmentDesiredInputSchema, AuditChunks: 1, AuditBytes: uint64(len(blueprint)), AuditSHA256: digest,
		ProjectionChunks: 1, ProjectionBytes: uint64(len(blueprint)), ProjectionSHA256: digest, DependencyDigest: digest})
	if err != nil {
		t.Fatal(err)
	}
	history := mysqlServingPublication{Attempt: ref, ServingProof: serving, FenceProof: fence,
		OriginalDesiredID: ids.New(ids.KindTask), OriginalDesiredRevision: 7, OriginalRuntime: inputs.PriorRuntime}
	record, err := encode(mysqlServingPublicationKind, history)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{mysqlServingPublicationKey(workID), blueprints.EnvironmentBlueprintRootKey(env, taskID),
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(env, taskID)}
	values := []*keyvalue.KeyValue{{Key: keys[0], Value: record, ModRevision: settled, Version: 1},
		{
			Key:         keys[1],
			Value:       seal,
			ModRevision: settled,
			Version:     1,
		}, {Key: keys[2], Value: projected, ModRevision: settled, Version: 1}}
	validate := func() ([]keyvalue.Condition, error) {
		return validateMySQLInstanceFinishPublication(ref, loaded, inputs, runtime, keys, values)
	}
	if guards, err := validate(); err != nil || len(guards) != 3 || guards[0].ModRevision != settled {
		t.Fatalf("later live revision hid a settled MySQL publication: %+v %v", guards, err)
	}
	values[2].ModRevision++
	if _, err := validate(); err == nil {
		t.Fatal("publication succeeded with a replaced historical Blueprint projection")
	}
	values[2].ModRevision--
	runtime.Compose.ArtifactId = ids.New(ids.KindConfig)
	if _, err := validate(); err == nil {
		t.Fatal("publication succeeded with a different reviewed runtime")
	}
	// Use the original artifact bytes again to isolate the history substitution.
	if err := proto.Unmarshal(artifact, runtime.Compose); err != nil {
		t.Fatal(err)
	}
	history.FenceProof = testInput("b")
	values[0].Value, err = encode(mysqlServingPublicationKind, history)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := validate(); err == nil {
		t.Fatal("publication succeeded with substituted predecessor fence evidence")
	}
}
