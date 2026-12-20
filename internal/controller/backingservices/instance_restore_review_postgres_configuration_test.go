package backingservices

import (
	"bytes"
	"context"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	materialization "github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	entryrecord "github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestDirectPostgresRestoreUsesExactImmutableImage(t *testing.T) {
	child := strings.Repeat("a", 64)
	config := strings.Repeat("b", 64)
	desired := core.Service{ID: ids.New(ids.KindService), Image: "postgres:16.13-alpine@sha256:" + child}
	hostImage := "sha256:" + config
	applied := &agentpb.ComposeService{ServiceId: desired.ID, ImageReference: hostImage,
		ImageOs: "linux", ImageArchitecture: "arm64", ImageVariant: "v8"}
	resolved := imagefetch.Plan{
		Requested:      "docker.io/library/postgres@sha256:" + child,
		Repository:     "docker.io/library/postgres",
		ManifestDigest: "sha256:" + child,
		ConfigDigest:   hostImage,
		Architecture:   "arm64",
		Variant:        "v8",
	}
	resolve := func(_ context.Context, reference, architecture string) (imagefetch.Plan, error) {
		if reference != resolved.Requested || architecture != "arm64" {
			t.Fatalf("restore resolved an alternate or mutable image reference: %q, %q", reference, architecture)
		}
		return resolved, nil
	}
	image, err := capturePostgresRestoreImage(t.Context(), desired, applied, hostImage, resolve)
	if err != nil || image.SelectedReference() != desired.Image || image.IndexDigest != child ||
		image.ChildDigest != child || image.ConfigDigest != config || image.Variant != "v8" {
		t.Fatalf("exact legacy host image proof failed: %+v, %v", image, err)
	}
	resolved.ConfigDigest = "sha256:" + strings.Repeat("c", 64)
	if _, err := capturePostgresRestoreImage(t.Context(), desired, applied, hostImage, resolve); err == nil {
		t.Fatal("accepted a different configuration digest from the acknowledged host image")
	}
	applied.ImageSelectedTag, applied.ImageRepository = image.SelectedTag, image.Repository
	applied.ImageReference = image.Reference()
	applied.ImageChildDigest, _ = hex.DecodeString(child)
	applied.ImageConfigDigest, _ = hex.DecodeString(config)
	applied.ImageIndexDigest = bytes.Repeat([]byte{0xcf}, 32)
	noResolve := func(context.Context, string, string) (imagefetch.Plan, error) {
		t.Fatal("re-resolved the registry despite durable exact OCI metadata")
		return imagefetch.Plan{}, nil
	}
	sealed, err := capturePostgresRestoreImage(t.Context(), desired, applied, hostImage, noResolve)
	if err != nil || sealed.IndexDigest == sealed.ChildDigest || sealed.ConfigDigest != config {
		t.Fatalf("durable OCI index and leaf identities were not retained: %+v, %v", sealed, err)
	}
}

func TestDirectPostgresRestoreUsesAcknowledgedEntryGeneration(t *testing.T) {
	envID, artifactID := ids.New(ids.KindEnvironment), ids.New(ids.KindConfig)
	entry, generation := ids.New(ids.KindEnvEntry), ids.New(ids.KindConfig)
	desired := environmentprojection.EnvironmentComposeProjection{EnvironmentID: envID, RenderGeneration: 3,
		Entries: []entryrecord.Record{{EnvironmentID: envID, CurrentValueGenerationID: generation,
			Entry: core.EnvEntry{
				ID:       entry,
				Kind:     core.EntryKindEnv,
				Key:      "POSTGRES_PASSWORD",
				Secret:   true,
				Exposure: []string{"all"},
			}}},
	}
	digest := strings.Repeat("ca", 32)
	snapshot := runtimeconfiguration.Snapshot{ID: ids.New(ids.KindConfig), EnvironmentID: envID, Generation: 2,
		Files: []materialization.Record{{StepID: ids.New(ids.KindStep), MaterializationID: ids.New(ids.KindConfig),
			EnvironmentID: envID, Destination: environmentfile.EnvFileName(envID), OutputKind: materialization.OutputGeneratedEnvironment,
			Mode: uint32(entrymaterialization.ModePrivate), Length: 77, SHA256: digest,
			Source: materialization.Source{Kind: materialization.SourceGeneratedEnvironment,
				GeneratedEnvironment: &materialization.GeneratedEnvironmentValueReference{FormatVersion: 1,
					Values: []materialization.GeneratedEnvironmentEntryReference{{Name: "POSTGRES_PASSWORD",
						Value: materialization.EntryValueReference{
							EntryID:           entry,
							ValueGenerationID: generation,
							Storage:           materialization.EntryValueStorageSecret,
						}}}}},
		}},
	}
	file, err := captureDirectRestoreFile(desired, snapshot, artifactID)
	if err != nil || file.GetArtifactId() != artifactID ||
		file.GetMaterializationId() != snapshot.Files[0].MaterializationID ||
		file.GetLength() != 77 ||
		hex.EncodeToString(file.GetSha256()) != digest {
		t.Fatalf("wrong retained file descriptor: %+v, %v", file, err)
	}
	priorID, candidateID, reviewID := ids.New(ids.KindService), ids.New(ids.KindService), ids.New(ids.KindPlan)
	priorName, candidateName := "gp-db-instance-"+strings.ToLower(
		priorID,
	), "gp-db-instance-"+strings.ToLower(
		candidateID,
	)
	snapshot.Files[0].ServiceID, snapshot.Files[0].ServiceName = priorID, priorName
	snapshot.Files[0].Destination = environmentfile.ServiceEnvFileName(envID, priorName)
	candidate, err := captureManagedPostgresRestoreFile(desired, snapshot, reviewID, candidateID)
	if err != nil || candidate.GetServiceId() != candidateID ||
		candidate.GetDestination() != environmentfile.ServiceEnvFileName(envID, candidateName) ||
		candidate.GetMaterializationId() != file.GetMaterializationId() || !bytes.Equal(candidate.GetSha256(), file.GetSha256()) ||
		snapshot.Files[0].ServiceID != priorID {
		t.Fatalf(
			"candidate did not preserve the protected source while moving only its own destination: %+v, %v",
			candidate,
			err,
		)
	}
	desired.Entries[0].CurrentValueGenerationID = ids.New(ids.KindConfig)
	if _, err := captureManagedPostgresRestoreFile(desired, snapshot, reviewID, candidateID); err == nil {
		t.Fatal("Managed restore accepted an older acknowledged configuration after a credential generation changed")
	}
	snapshot.Files[0].ServiceID, snapshot.Files[0].ServiceName = "", ""
	snapshot.Files[0].Destination = environmentfile.EnvFileName(envID)
	if _, err := captureDirectRestoreFile(desired, snapshot, artifactID); err == nil {
		t.Fatal("accepted an older acknowledged configuration after a credential generation changed")
	}
}
