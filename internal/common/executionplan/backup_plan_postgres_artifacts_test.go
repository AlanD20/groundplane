package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestPostgresBackupAcceptsExactRestoredImageIdentity(t *testing.T) {
	index := bytes.Repeat([]byte{1}, sha256.Size)
	child := bytes.Repeat([]byte{2}, sha256.Size)
	config := bytes.Repeat([]byte{3}, sha256.Size)
	digestLabel := func(digest []byte) string { return "sha256:" + hex.EncodeToString(digest) }
	service := &agentpb.ComposeService{
		ImageRepository: "postgres", ImageReference: "postgres@" + digestLabel(child), ImageSelectedTag: "16.13-alpine",
		ImageIndexDigest: index, ImageChildDigest: child, ImageConfigDigest: config, ImageOs: "linux", ImageArchitecture: "amd64",
		PostgresToolsImage: "postgres-toolbox",
		ExpectedLabels: []*agentpb.LabelPair{
			{
				Key:   labelImageIndexDigest,
				Value: digestLabel(index),
			}, {Key: labelImageChildDigest, Value: digestLabel(child)},
			{Key: labelImageConfigDigest, Value: digestLabel(config)}, {Key: labelImagePlatform, Value: "linux/amd64"},
		},
	}
	release := postgres16protocol.ManagedReleaseIndex{Image: service.PostgresToolsImage}
	for _, identity := range [][]byte{child, config} {
		if !backupPostgresArtifactImage(service, &agentpb.BackupServiceFact{LocalImageIdSha256: identity}, release) {
			t.Fatalf("backup refused the exact restored PostgreSQL image %x", identity)
		}
	}
	if backupPostgresArtifactImage(service, &agentpb.BackupServiceFact{LocalImageIdSha256: index}, release) {
		t.Fatal("backup accepted the index as the local PostgreSQL image")
	}
	service.ImageSelectedTag = "17-alpine"
	if backupPostgresArtifactImage(service, &agentpb.BackupServiceFact{LocalImageIdSha256: child}, release) {
		t.Fatal("backup accepted an unsupported PostgreSQL major through the restored image path")
	}
	service.ImageRepository, service.ImageReference, service.ImageSelectedTag = "mysql", "mysql@"+digestLabel(
		child,
	), "8.4.10"
	service.PostgresToolsImage = ""
	for _, identity := range [][]byte{child, config} {
		if !backupMySQLArtifactImage(service, &agentpb.BackupServiceFact{LocalImageIdSha256: identity}) {
			t.Fatalf("backup refused the exact restored MySQL image %x", identity)
		}
	}
	if backupMySQLArtifactImage(service, &agentpb.BackupServiceFact{LocalImageIdSha256: index}) {
		t.Fatal("backup accepted the index as the local MySQL image")
	}
	service.ImageSelectedTag = "9.0"
	if backupMySQLArtifactImage(service, &agentpb.BackupServiceFact{LocalImageIdSha256: child}) {
		t.Fatal("backup accepted an unsupported MySQL release through the restored image path")
	}
}
