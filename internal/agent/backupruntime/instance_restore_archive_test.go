//go:build linux

package backupruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	"github.com/AlanD20/groundplane/internal/agent/backupartifact"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/internal/infra/backupvolumefs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestInstanceRestoreArchiveBindsPointObjectAndBounds(t *testing.T) {
	selection, _ := instanceRestoreFixture(t)
	for _, test := range []struct {
		name   string
		change func(*backupartifact.InstanceRestoreSelection)
	}{
		{"wrong point", func(s *backupartifact.InstanceRestoreSelection) { s.PointID = ids.New(ids.KindRecoveryPoint) }},
		{"wrong source", func(s *backupartifact.InstanceRestoreSelection) { s.SourceID = ids.New(ids.KindBackupSource) }},
		{"wrong environment", func(s *backupartifact.InstanceRestoreSelection) {
			s.EnvironmentID = ids.New(ids.KindEnvironment)
		}},
		{"lost discriminator", func(s *backupartifact.InstanceRestoreSelection) { s.Object.Discriminator = nil }},
		{"missing key era", func(s *backupartifact.InstanceRestoreSelection) { s.Encryption.KeyEra = nil }},
		{"exceeded staging bounds", func(s *backupartifact.InstanceRestoreSelection) { s.Staging.MaxEntries = 1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := selection
			changed.Object = proto.CloneOf(selection.Object)
			changed.Staging = proto.CloneOf(selection.Staging)
			changed.Encryption = proto.CloneOf(selection.Encryption)
			test.change(&changed)
			if authority, err := backupartifact.NewInstanceRestoreAuthority(changed); err == nil || authority != nil {
				t.Fatalf("accepted substituted instance restore authority: %v", err)
			}
		})
	}

	authority, err := backupartifact.NewInstanceRestoreAuthority(selection)
	if err != nil {
		t.Fatal(err)
	}
	selection.Object.ObjectKey = "mutated by caller"
	first, _ := authority.InstanceSelection()
	first.Object.ObjectKey = "mutated through view"
	second, _ := authority.InstanceSelection()
	if first.Object.ObjectKey == second.Object.ObjectKey || selection.Object.ObjectKey == second.Object.ObjectKey {
		t.Fatal("returned view or input changed the sealed object selection")
	}
}

func TestInstanceRestoreArchiveBindsNativeScope(t *testing.T) {
	selection, _ := instanceRestoreFixture(t)
	artifact := &agentpb.BackupInstanceRestoreArtifact{
		BackingProjectId: ids.New(ids.KindProject), BackingServiceId: ids.New(ids.KindService),
		EnvironmentId: selection.EnvironmentID, SourceId: selection.SourceID, PointId: selection.PointID,
		PointModRevision: 7, Object: selection.Object, ExpectedEvidence: selection.ExpectedEvidence,
		Encryption: selection.Encryption, Archive: selection.Archive, Staging: selection.Staging,
	}
	encoded, reference, err := executionplan.CaptureBackupInstanceRestoreArtifact(ids.New(ids.KindPlan), artifact)
	if err != nil {
		t.Fatal(err)
	}
	consumers := sha256.Sum256([]byte("consumer scope"))
	runtime := sha256.Sum256([]byte("approved runtime configuration"))
	absence := postgresCandidateInput("attested missing primary")
	plan := backingchange.Plan{
		ID: ids.New(ids.KindPlan), BackingProject: artifact.BackingProjectId,
		Environment: artifact.EnvironmentId, Service: artifact.BackingServiceId,
		Operation: backingchange.RestoreInstance, Mode: backingchange.Direct, Maintenance: true,
		RecoveryPoint: artifact.PointId, RestoreArtifact: &reference, CandidateVolume: ids.New(ids.KindVolume), PriorAbsence: &absence,
		CandidateInput: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: hex.EncodeToString(runtime[:])},
		Consumers:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: hex.EncodeToString(consumers[:])},
	}
	if authorized, err := openInstanceRestoreArchiveAuthority(plan, encoded); err != nil || authorized == nil {
		t.Fatalf("opening approved attachment: %v", err)
	}
	for _, test := range []struct {
		name   string
		change func(*backingchange.Plan)
	}{
		{"wrong project", func(p *backingchange.Plan) { p.BackingProject = ids.New(ids.KindProject) }},
		{"wrong environment", func(p *backingchange.Plan) { p.Environment = ids.New(ids.KindEnvironment) }},
		{"wrong service", func(p *backingchange.Plan) { p.Service = ids.New(ids.KindService) }},
		{"wrong point", func(p *backingchange.Plan) { p.RecoveryPoint = ids.New(ids.KindRecoveryPoint) }},
		{"missing restore artifact", func(p *backingchange.Plan) { p.RestoreArtifact = nil }},
		{"runtime input used as restore artifact", func(p *backingchange.Plan) { p.RestoreArtifact = &p.CandidateInput }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := plan
			test.change(&changed)
			if authority, err := openInstanceRestoreArchiveAuthority(changed, encoded); err == nil || authority != nil {
				t.Fatalf("opened authenticated bytes for a different native scope: %v", err)
			}
		})
	}
	flipped := bytes.Clone(encoded)
	flipped[len(flipped)-1] ^= 1
	if authority, err := openInstanceRestoreArchiveAuthority(plan, flipped); err == nil || authority != nil {
		t.Fatalf("opened bytes with a mismatched native reference: %v", err)
	}
}

func TestInstanceRestoreArchiveAuthenticatesAndMaterializesExactPoint(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("backupstage admission requires a root-owned private namespace")
	}
	selection, encrypted := instanceRestoreFixture(t)
	ctx := t.Context()
	root := t.TempDir()
	if err := os.Chown(root, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	recovery, err := backupstage.OpenRecovery(ctx, backupstage.Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	stager, _, err := recovery.Complete(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stager.Close(context.Background()) })
	stageIDs := backupstage.IDs{Task: ids.New(ids.KindTask), Step: "engine-restore", Point: selection.PointID}
	stage, err := stager.Prepare(ctx, stageIDs, backupstage.Bounded(
		selection.ExpectedEvidence.SourceSizeBytes+selection.ExpectedEvidence.StoredSizeBytes))
	if err != nil {
		t.Fatal(err)
	}
	store := &instanceArchiveRestoreStore{content: encrypted.ciphertext}
	authority, err := backupartifact.NewInstanceRestoreAuthority(selection)
	if err != nil {
		t.Fatal(err)
	}
	input := backupartifact.DownloadInput{
		Authority: authority,
		Stage:     stage,
		Store:     store,
		Identity:  encrypted.identity,
	}
	wrongKey, err := ageinfra.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	substituted := input
	substituted.Identity = []byte(wrongKey.Identity)
	if archive, err := downloadInstanceRestoreArchive(ctx, substituted); err == nil || archive != nil ||
		store.requests != 0 {
		t.Fatalf("wrong age key reached the object provider: %v, %d GETs", err, store.requests)
	}
	archive, err := downloadInstanceRestoreArchive(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.materialize(ctx, nil); err == nil {
		t.Fatal("materialization accepted a missing candidate owner")
	}
	if store.requests != 1 || store.object.Artifact.Key != selection.Object.ObjectKey ||
		store.object.Discriminator != (backupobject.Discriminator{Kind: backupobject.DiscriminatorVersionID, Value: "version-1"}) ||
		store.object.Artifact.SourceFormat != backupobject.SourceFormatMySQLInstance {
		t.Fatalf("GET did not request the sealed instance object: %+v", store.object)
	}
	destination := t.TempDir()
	fd, device, inode := openInstanceTestDirectory(t, destination)
	proof, err := archive.materializeDirectory(ctx, fd, device, inode)
	if err != nil {
		t.Fatal(err)
	}
	if proof.PointID != selection.PointID || proof.Device != device || proof.Inode != inode ||
		!proto.Equal(proof.Object, selection.Object) || !proto.Equal(proof.Archive, selection.Archive) ||
		!proto.Equal(proof.Evidence, selection.ExpectedEvidence) || proof.Finals.GetSameInode() ||
		proof.Finals.GetSourceRelativeName() != executionplan.BackupSourceStagingFinal ||
		proof.Finals.GetStoredRelativeName() != executionplan.BackupStoredStagingFinal {
		t.Fatalf("materialization did not return the exact instance proof: %+v", proof)
	}
	rows, err := os.ReadFile(filepath.Join(destination, "dump", "app@@0.tsv.zst"))
	if err != nil || string(rows) != "expected recovered row bytes" {
		t.Fatalf("materialized data = %q, %v", rows, err)
	}

	stageIDs.Step = "corrupted-download"
	stage, err = stager.Prepare(ctx, stageIDs, backupstage.Bounded(
		selection.ExpectedEvidence.SourceSizeBytes+selection.ExpectedEvidence.StoredSizeBytes))
	if err != nil {
		t.Fatal(err)
	}
	ciphertext := bytes.Clone(encrypted.ciphertext)
	ciphertext[len(ciphertext)-1] ^= 1
	input.Stage = stage
	input.Store = &instanceArchiveRestoreStore{content: ciphertext}
	if archive, err := downloadInstanceRestoreArchive(ctx, input); err == nil || archive != nil {
		t.Fatalf("tampered ciphertext opened the instance restore archive: %v", err)
	}
}

type instanceRestoreEncryptedFixture struct {
	ciphertext []byte
	identity   []byte
}

func instanceRestoreFixture(t *testing.T) (
	backupartifact.InstanceRestoreSelection,
	instanceRestoreEncryptedFixture,
) {
	t.Helper()
	ctx := t.Context()
	origin := t.TempDir()
	dump := filepath.Join(origin, "dump")
	if err := os.Mkdir(dump, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"@.json":           "{}",
		"@.done.json":      "{}",
		"@.checksums.json": "{}",
		"app@@0.tsv.zst":   "expected recovered row bytes",
	} {
		if err := os.WriteFile(filepath.Join(dump, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fd, device, inode := openInstanceTestDirectory(t, origin)
	bounds := backupvolumefs.InstanceArchiveBounds{MaxEntries: 16, MaxTreeBytes: 1024, MaxPlaintextBytes: 16 << 10}
	stage, err := backupvolumefs.OpenInstanceStage(ctx, fd, device, inode, bounds)
	_ = fd.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Close()
	var plaintext bytes.Buffer
	archive, err := stage.Capture(ctx, &plaintext, backupobject.SourceFormatMySQLInstance)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ageinfra.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	var ciphertext bytes.Buffer
	if err := ageinfra.EncryptStream(ctx, key.Recipient, bytes.NewReader(plaintext.Bytes()), &ciphertext, func() {}); err != nil {
		t.Fatal(err)
	}
	encryptionRecipient := sha256.Sum256([]byte(key.Recipient))
	retainedCiphertext := sha256.Sum256(ciphertext.Bytes())
	catalogInventory := sha256.Sum256([]byte("fixture catalog"))
	revision := &agentpb.RevisionDigest{ModRevision: 7, Sha256: catalogInventory[:]}
	environmentID, sourceID, pointID := ids.New(
		ids.KindEnvironment,
	), ids.New(
		ids.KindBackupSource,
	), ids.New(
		ids.KindRecoveryPoint,
	)
	selection := backupartifact.InstanceRestoreSelection{
		EnvironmentID: environmentID, SourceID: sourceID, PointID: pointID,
		Object: &agentpb.BackupObjectIdentity{
			Connector: &agentpb.BackupConnectorAuthority{
				ConnectorId: ids.New(ids.KindConnector), Connector: revision,
				CanonicalEndpointUrl: "https://s3.example.test", Region: "us-east-1", PathStyle: proto.Bool(true),
				Prefix: "backup/", AccessKeySlotId: "access", SecretKeySlotId: "secret",
				AccessKeySlot: revision, SecretKeySlot: revision,
			},
			Bucket: "groundplane-backups", ObjectKey: "backup/" + environmentID + "/" + sourceID + "/" + pointID + "/artifact.bin",
			Discriminator: &agentpb.BackupObjectIdentity_VersionId{
				VersionId: &agentpb.BackupS3VersionId{Value: "version-1"},
			},
		},
		ExpectedEvidence: &agentpb.BackupArtifactEvidence{
			SourceSizeBytes: archive.Archive.Source.SizeBytes, SourceSha256: archive.Archive.Source.SHA256[:],
			StoredSizeBytes: uint64(ciphertext.Len()), StoredSha256: retainedCiphertext[:],
		},
		Encryption: &agentpb.BackupEncryptionAuthority{
			Kind: agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE, KeyEra: proto.Uint64(1),
			SecretSlotId: backupsecret.OperatorOldAgeIdentitySlotID, RecipientSha256: encryptionRecipient[:],
		},
		Archive: &agentpb.BackupInstanceArchiveEvidence{
			Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
			AdapterContractVersion: backupobject.InstanceAdapterContractVersion,
			SourceServerVersion:    "8.4.13", BackupToolVersion: "8.4.13",
			CatalogInventorySha256: catalogInventory[:],
			ContentManifestSha256:  archive.Archive.Archive.ContentManifestSHA256[:],
			FullTreeSha256:         archive.Archive.Archive.FullTreeSHA256[:],
			EntryCount:             archive.Archive.Archive.EntryCount, TreeSizeBytes: archive.TreeSizeBytes,
		},
		Staging: &agentpb.BackupInstanceStagingAuthority{
			MaxEntries: bounds.MaxEntries, MaxTreeBytes: bounds.MaxTreeBytes, MaxPlaintextBytes: bounds.MaxPlaintextBytes,
		},
	}
	return selection, instanceRestoreEncryptedFixture{ciphertext: ciphertext.Bytes(), identity: []byte(key.Identity)}
}

func openInstanceTestDirectory(t *testing.T, name string) (*os.File, uint64, uint64) {
	t.Helper()
	fd, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	var stat unix.Stat_t
	if err := unix.Fstat(int(fd.Fd()), &stat); err != nil {
		_ = fd.Close()
		t.Fatal(err)
	}
	return fd, uint64(stat.Dev), stat.Ino
}

type instanceArchiveRestoreStore struct {
	content  []byte
	object   backupobject.Object
	requests int
}

func (store *instanceArchiveRestoreStore) GetExact(_ context.Context, object backupobject.Object, dst io.Writer) error {
	store.requests++
	store.object = object
	_, err := dst.Write(store.content)
	return err
}

func (*instanceArchiveRestoreStore) PutExact(
	context.Context,
	backupobject.Artifact,
	io.ReaderAt,
) (backupobject.Object, error) {
	return backupobject.Object{}, errors.New("instance restore issued a PUT")
}

func (*instanceArchiveRestoreStore) HeadExact(
	context.Context,
	backupobject.Artifact,
	*backupobject.Discriminator,
) (backupobject.HeadResult, error) {
	return backupobject.HeadResult{}, errors.New("instance restore selected a HEAD")
}

func (*instanceArchiveRestoreStore) DeleteExact(context.Context, backupobject.Object) error {
	return errors.New("instance restore issued a DELETE")
}
