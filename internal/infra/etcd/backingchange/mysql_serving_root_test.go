package backingchange

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLServingRootReviewPinsAcknowledgedFileAndExactGeneration(t *testing.T) {
	ctx := t.Context()
	store, _, _, now := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	configurations, err := runtimeconfiguration.New(repository.store)
	if err != nil {
		t.Fatal(err)
	}
	env, entry, generation, artifact := ids.New(
		ids.KindEnvironment,
	), ids.New(
		ids.KindEnvEntry,
	), ids.New(
		ids.KindConfig,
	), ids.New(
		ids.KindConfig,
	)
	ciphertext := []byte{0xbb, 0x7a, 0x19}
	cipherDigest := sha256.Sum256(ciphertext)
	root := entryvalues.SecretGeneration{EnvironmentID: env, EntryID: entry, GenerationID: generation,
		EnvelopeVersion: 1, Cipher: "age-x25519", DigestAlgorithm: "sha256", CiphertextSHA256: hex.EncodeToString(cipherDigest[:]),
		Ciphertext: ciphertext, CreatedAt: now}
	put := func(key string, value []byte) int64 {
		t.Helper()
		return store.commit(
			t,
			workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}},
		)
	}
	rootRaw, err := entryvalues.EncodeSecret(root)
	if err != nil {
		t.Fatal(err)
	}
	rootKey := entryvalues.SecretKey(entry, generation)
	rootRevision := put(rootKey, rootRaw)
	fileDigest := bytes.Repeat([]byte{0xac}, 32)
	file := taskmaterialization.Record{StepID: ids.New(ids.KindStep), MaterializationID: ids.New(ids.KindConfig),
		EnvironmentID: env, Destination: "secrets/.env." + env, OutputKind: taskmaterialization.OutputGeneratedEnvironment,
		Mode: 0o600, Length: 77, SHA256: hex.EncodeToString(fileDigest),
		Source: taskmaterialization.Source{Kind: taskmaterialization.SourceGeneratedEnvironment,
			GeneratedEnvironment: &taskmaterialization.GeneratedEnvironmentValueReference{FormatVersion: 1,
				Values: []taskmaterialization.GeneratedEnvironmentEntryReference{
					{Name: executionplan.MySQLServingRootEntryName,
						Value: taskmaterialization.EntryValueReference{EntryID: entry, ValueGenerationID: generation,
							Storage: taskmaterialization.EntryValueStorageSecret}},
				}}},
	}
	reference, err := configurations.Stage(
		ctx,
		runtimeconfiguration.Snapshot{ID: ids.New(ids.KindConfig), EnvironmentID: env,
			Generation: 2, Files: []taskmaterialization.Record{file}},
	)
	if err != nil {
		t.Fatal(err)
	}
	head, err := runtimeconfiguration.EncodeReference(reference)
	if err != nil {
		t.Fatal(err)
	}
	headRevision := put(runtimeconfiguration.HeadKey(env), head)
	runtime := &agentpb.BackingInstanceRuntime{
		ImageReference: "docker.io/library/mysql:8.4.13@sha256:" + hex.EncodeToString(fileDigest),
		Compose:        &agentpb.ComposeArtifact{OwnerId: env, ArtifactId: artifact},
		Files: []*agentpb.MaterializeFile{
			{ArtifactId: artifact, EnvironmentId: env, MaterializationId: file.MaterializationID,
				Destination: file.Destination, OutputKind: agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV,
				Mode: 0o600, Length: file.Length, Sha256: fileDigest},
		},
	}
	wantDigest := sha256.Sum256(rootRaw)
	pin, guards, err := repository.ReviewMySQLServingRoot(ctx, runtime, store.revision)
	if err != nil || pin.GetEntryId() != entry || pin.GetGenerationId() != generation ||
		pin.GetEncryptedGeneration().
			GetModRevision() !=
			rootRevision || !bytes.Equal(pin.GetEncryptedGeneration().GetSha256(), wantDigest[:]) ||
		len(guards) != 2 || guards[0].ModRevision != headRevision || guards[1].Key != rootKey {
		t.Fatalf("review failed to capture exact protected serving root generation: %v", err)
	}
	changed := proto.CloneOf(runtime)
	changed.Files[0].MaterializationId = ids.New(ids.KindConfig)
	if _, _, err := repository.ReviewMySQLServingRoot(ctx, changed, store.revision); err == nil {
		t.Fatal("review accepted an unacknowledged materialization")
	}
	put(rootKey, rootRaw)
	if _, _, err := repository.ReviewMySQLServingRoot(ctx, runtime, store.revision); err == nil {
		t.Fatal("review accepted a rewritten supposedly immutable credential generation")
	}
}
