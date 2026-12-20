package backupobject

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	InstanceAdapterContractVersion = 1
	MaximumInstanceEntries         = 1 << 20
	instanceMetadataCount          = 19
	metadataInstanceContract       = "groundplane-instance-adapter-contract"
	metadataInstanceInventory      = "groundplane-instance-inventory-sha256"
	metadataInstanceManifest       = "groundplane-instance-manifest-sha256"
	metadataInstanceTree           = "groundplane-instance-tree-sha256"
	metadataInstanceEntries        = "groundplane-instance-entry-count"
	metadataInstanceTreeSize       = "groundplane-instance-tree-size-bytes"
)

func (format SourceFormat) IsInstance() bool {
	return format == SourceFormatPostgresInstance || format == SourceFormatMySQLInstance
}

// InstanceArchiveEvidence authenticates the engine catalog inventory and the
// canonical private staging tree without publishing database names or roles.
// Format is owned by the object and also bound by the machine receipt.
type InstanceArchiveEvidence struct {
	AdapterContractVersion uint32 `json:"adapter_contract_version"`
	SourceServerVersion    string `json:"source_server_version"`
	BackupToolVersion      string `json:"backup_tool_version"`
	CatalogInventorySHA256 string `json:"catalog_inventory_sha256"`
	ContentManifestSHA256  string `json:"content_manifest_sha256"`
	FullTreeSHA256         string `json:"full_tree_sha256"`
	EntryCount             uint64 `json:"entry_count"`
	TreeSizeBytes          uint64 `json:"tree_size_bytes"`
}

func (instance InstanceArchiveEvidence) Validate(format SourceFormat, sourceSize uint64) error {
	if instance.AdapterContractVersion != InstanceAdapterContractVersion || !format.IsInstance() ||
		instance.TreeSizeBytes == 0 || instance.TreeSizeBytes > sourceSize ||
		instance.EntryCount == 0 || instance.EntryCount > MaximumInstanceEntries ||
		!validInstanceDigest(instance.CatalogInventorySHA256) ||
		!validInstanceDigest(instance.ContentManifestSHA256) || !validInstanceDigest(instance.FullTreeSHA256) ||
		!validInstanceVersions(format, instance.SourceServerVersion, instance.BackupToolVersion) {
		return errs.New(errs.KindValidationFailed, "database instance archive evidence is invalid")
	}
	return nil
}

func validInstanceVersions(format SourceFormat, server, tool string) bool {
	if !validMetadataVersion(server) || !validMetadataVersion(tool) {
		return false
	}
	if format == SourceFormatPostgresInstance {
		parsedServer, serverErr := postgres16protocol.ParseServerVersion(server)
		parsedTool, toolErr := postgres16protocol.ParseServerVersion(tool)
		return serverErr == nil && toolErr == nil && parsedServer == server && parsedTool == tool
	}
	return mysql84protocol.ValidateObservedServerVersion(server) == nil &&
		mysql84protocol.ValidateObservedServerVersion(tool) == nil
}

func validInstanceDigest(value string) bool {
	if len(value) != 2*sha256.Size || strings.ToLower(value) != value {
		return false
	}
	var digest [sha256.Size]byte
	_, err := hex.Decode(digest[:], []byte(value))
	return err == nil && digest != ([sha256.Size]byte{})
}

func (instance InstanceArchiveEvidence) addMetadata(metadata map[string]string) {
	metadata[metadataInstanceContract] = strconv.FormatUint(uint64(instance.AdapterContractVersion), 10)
	metadata[metadataInstanceInventory] = instance.CatalogInventorySHA256
	metadata[metadataInstanceManifest] = instance.ContentManifestSHA256
	metadata[metadataInstanceTree] = instance.FullTreeSHA256
	metadata[metadataInstanceEntries] = strconv.FormatUint(instance.EntryCount, 10)
	metadata[metadataInstanceTreeSize] = strconv.FormatUint(instance.TreeSizeBytes, 10)
}
