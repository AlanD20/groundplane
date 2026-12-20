package backupruntime

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/adapterprocedure"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BackupInstanceSourceSnapshot captures the selected Backing Service's exact
// acknowledged runtime and archive bounds. The assigned work authority carries
// adapter tooling, socket or password-slot references separately.
type BackupInstanceSourceSnapshot struct {
	BackingProjectID       string              `json:"backing_project_id"`
	BackingEnvironmentID   string              `json:"backing_environment_id"`
	BackingServiceID       string              `json:"backing_service_id"`
	BackingServiceRevision int64               `json:"backing_service_revision"`
	RuntimeRevision        int64               `json:"runtime_revision"`
	RuntimeSHA256          string              `json:"runtime_sha256"`
	ManagedPrimaryRevision int64               `json:"managed_primary_revision,omitempty"`
	ManagedPrimarySHA256   string              `json:"managed_primary_sha256,omitempty"`
	IntentRevision         int64               `json:"intent_revision"`
	IntentSHA256           string              `json:"intent_sha256"`
	DockerDataVolumeName   string              `json:"docker_data_volume_name"`
	Format                 BackupRuntimeFormat `json:"format"`
	AdapterContractVersion uint32              `json:"adapter_contract_version"`
	MaxTreeBytes           uint64              `json:"max_tree_bytes"`
	MaxPlaintextBytes      uint64              `json:"max_plaintext_bytes"`
	MaxEntries             uint64              `json:"max_entries"`
}

// BackupInstancePointIdentity binds the point to its stable Backing Project
// and records the original runtime identity for provenance. The target
// snapshot separately supplies the Backing Environment and Service IDs.
type BackupInstancePointIdentity struct {
	BackingProjectID string `json:"backing_project_id"`
	RuntimeSHA256    string `json:"runtime_sha256"`
}

type BackupInstanceArchiveEvidence = backupobject.InstanceArchiveEvidence

func InstanceArchiveEvidenceFromWire(value *agentpb.BackupInstanceArchiveEvidence, format BackupRuntimeFormat,
	plaintextSize uint64,
) (BackupInstanceArchiveEvidence, error) {
	if value == nil || !instanceWireFormatMatches(value.Format, format) {
		return BackupInstanceArchiveEvidence{}, invalidBackupRuntimeRecord(
			"instance archive kind differs from the sealed source",
		)
	}
	evidence := BackupInstanceArchiveEvidence{
		AdapterContractVersion: value.AdapterContractVersion,
		SourceServerVersion:    value.SourceServerVersion,
		BackupToolVersion:      value.BackupToolVersion,
		CatalogInventorySHA256: hex.EncodeToString(value.CatalogInventorySha256),
		ContentManifestSHA256:  hex.EncodeToString(value.ContentManifestSha256),
		FullTreeSHA256:         hex.EncodeToString(value.FullTreeSha256),
		EntryCount:             value.EntryCount,
		TreeSizeBytes:          value.TreeSizeBytes,
	}
	if err := evidence.Validate(backupobject.SourceFormat(format), plaintextSize); err != nil {
		return BackupInstanceArchiveEvidence{}, err
	}
	return evidence, nil
}

func instanceWireFormatMatches(wire agentpb.BackupInstanceArchiveFormat, format BackupRuntimeFormat) bool {
	return (wire == agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 &&
		format == BackupRuntimeFormatPostgresInstance) ||
		(wire == agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 &&
			format == BackupRuntimeFormatMySQLInstance)
}

func validateBackupInstanceSource(snapshot *BackupInstanceSourceSnapshot) bool {
	return snapshot != nil && ids.Validate(ids.KindProject, snapshot.BackingProjectID) == nil &&
		ids.Validate(ids.KindEnvironment, snapshot.BackingEnvironmentID) == nil &&
		ids.Validate(ids.KindService, snapshot.BackingServiceID) == nil && snapshot.BackingServiceRevision > 0 &&
		snapshot.RuntimeRevision > 0 && recordcodec.ValidNonZeroSHA256(snapshot.RuntimeSHA256) &&
		(snapshot.ManagedPrimaryRevision == 0 && snapshot.ManagedPrimarySHA256 == "" ||
			snapshot.Format == BackupRuntimeFormatPostgresInstance && snapshot.ManagedPrimaryRevision > 0 &&
				recordcodec.ValidNonZeroSHA256(snapshot.ManagedPrimarySHA256)) &&
		snapshot.IntentRevision > 0 && recordcodec.ValidNonZeroSHA256(snapshot.IntentSHA256) &&
		validInstanceDockerDataVolumeName(snapshot.DockerDataVolumeName) &&
		backupobject.SourceFormat(snapshot.Format).IsInstance() &&
		snapshot.AdapterContractVersion == backupobject.InstanceAdapterContractVersion &&
		snapshot.MaxTreeBytes > 0 && snapshot.MaxTreeBytes <= snapshot.MaxPlaintextBytes &&
		snapshot.MaxPlaintextBytes <= backupformat.MaxAgeSourceBytes && snapshot.MaxEntries > 0 &&
		snapshot.MaxEntries <= backupobject.MaximumInstanceEntries
}

// BindManagedPostgresPrimary seals the exact physical PostgreSQL runtime in a
// snapshot whose logical Backing identity and installation revision are set.
func (snapshot *BackupInstanceSourceSnapshot) BindManagedPostgresPrimary(
	primary *agentpb.ManagedPostgresCommandPrimary,
) error {
	digest, err := snapshot.managedPrimaryDigest(primary)
	if err != nil {
		return err
	}
	snapshot.ManagedPrimarySHA256 = digest
	return nil
}

func (snapshot *BackupInstanceSourceSnapshot) MatchesManagedPostgresPrimary(
	primary *agentpb.ManagedPostgresCommandPrimary,
) bool {
	digest, err := snapshot.managedPrimaryDigest(primary)
	return err == nil && digest == snapshot.ManagedPrimarySHA256
}

func (snapshot *BackupInstanceSourceSnapshot) managedPrimaryDigest(
	primary *agentpb.ManagedPostgresCommandPrimary,
) (string, error) {
	if snapshot != nil && snapshot.ManagedPrimaryRevision == 0 && primary == nil {
		return "", nil
	}
	if snapshot == nil || snapshot.Format != BackupRuntimeFormatPostgresInstance ||
		snapshot.ManagedPrimaryRevision <= 0 ||
		!adapterprocedure.ValidManagedPostgresPrimary(primary, snapshot.BackingServiceID) ||
		primary.GetProjectId() != snapshot.BackingProjectID ||
		primary.GetEnvironmentId() != snapshot.BackingEnvironmentID {
		return "", invalidBackupRuntimeRecord(
			"instance backup does not identify its captured Managed PostgreSQL primary",
		)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(primary)
	if err != nil {
		return "", invalidBackupRuntimeRecord("instance backup Managed PostgreSQL primary could not be sealed")
	}
	defer clear(raw)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func validInstanceDockerDataVolumeName(value string) bool {
	const prefix = "gp_vol_"
	id, ok := strings.CutPrefix(value, prefix)
	return ok && id == strings.ToLower(id) && strings.HasPrefix(id, "vol_") &&
		ids.Validate(ids.KindVolume, "vol_"+strings.ToUpper(strings.TrimPrefix(id, "vol_"))) == nil
}

func validateSelectedInstanceArchive(format BackupRuntimeFormat, archive BackupInstanceArchiveEvidence,
	evidence BackupArtifactEvidence,
) error {
	if !backupobject.SourceFormat(format).IsInstance() {
		if archive != (BackupInstanceArchiveEvidence{}) {
			return invalidBackupRuntimeRecord("non-instance source carries instance archive evidence")
		}
		return nil
	}
	return archive.Validate(backupobject.SourceFormat(format), evidence.SourceSizeBytes)
}

func validateInstancePointIdentity(kind BackupRuntimeSourceKind, identity BackupInstancePointIdentity) error {
	if kind == BackupRuntimeSourceInstance {
		if ids.Validate(ids.KindProject, identity.BackingProjectID) == nil &&
			recordcodec.ValidNonZeroSHA256(identity.RuntimeSHA256) {
			return nil
		}
		return invalidBackupRuntimeRecord("instance recovery point lacks captured Backing Service identity")
	}
	if identity != (BackupInstancePointIdentity{}) {
		return invalidBackupRuntimeRecord("non-instance recovery point carries instance identity")
	}
	return nil
}

func backupInstancePointIdentity(source *BackupInstanceSourceSnapshot) BackupInstancePointIdentity {
	if source == nil {
		return BackupInstancePointIdentity{}
	}
	return BackupInstancePointIdentity{BackingProjectID: source.BackingProjectID, RuntimeSHA256: source.RuntimeSHA256}
}
