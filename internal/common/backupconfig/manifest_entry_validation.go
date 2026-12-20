package backupconfig

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func validateEntries(entries []Entry) error {
	if len(entries) > MaxEntries {
		return archiveError("Config entry count exceeds its limit")
	}
	var total uint64
	for index := range entries {
		entry := entries[index]
		if index > 0 && entries[index-1].ID >= entry.ID {
			return archiveError("Config entries are not in unique raw-byte stable-ID order")
		}
		if err := ValidateEntry(entry); err != nil {
			return err
		}
		if total > MaxTotalSelectedValueBytes-entry.Value.SizeBytes {
			return archiveError("Config selected value total exceeds its byte limit")
		}
		total += entry.Value.SizeBytes
	}
	_, err := ResolveAliasOrdinals(entries)
	return err
}

// ValidateEntry is the single archive-level Entry grammar used after decoding
// canonical manifests or schema-one transfer metadata.
func ValidateEntry(entry Entry) error {
	if ids.Validate(ids.KindEnvEntry, entry.ID) != nil {
		return archiveError("Config Entry has an invalid stable ID")
	}
	if entry.Value.Path != "values/"+entry.ID {
		return archiveError("Config Entry value path does not match its stable ID")
	}
	if entry.Value.SizeBytes > MaxSelectedValueBytes {
		return archiveError("Config Entry selected value exceeds its byte limit")
	}
	if entry.Encryption != "" && entry.Encryption != "age" && entry.Encryption != "none" {
		return archiveError("Config Entry encryption is invalid")
	}

	switch entry.Metadata.Kind {
	case MetadataEnvironment:
		if !validEnvironmentKey(entry.Metadata.Environment.Key) ||
			entry.Metadata.File != (FileMetadata{}) {
			return archiveError("Config Entry environment metadata is invalid")
		}
	case MetadataFile:
		if entry.Metadata.Environment != (EnvironmentMetadata{}) ||
			len(entry.Metadata.File.Path) > 240 ||
			entrymaterialization.ValidateDesiredDestination(entry.Metadata.File.Path) != nil {
			return archiveError("Config Entry file metadata is invalid")
		}
		wantMode := uint32(0444)
		if entry.Secret {
			wantMode = 0600
		}
		if entry.Metadata.File.Mode != wantMode {
			return archiveError("Config Entry file mode does not match its secret classification")
		}
	default:
		return archiveError("Config Entry metadata kind is invalid")
	}

	switch entry.Exposure.Kind {
	case ExposureReferences:
		if len(entry.Exposure.ServiceIDs) != 0 || entry.Metadata.Kind != MetadataEnvironment ||
			entry.Source.Kind != SourceLiteral {
			return archiveError("Config references exposure requires a literal Environment variable")
		}
	case ExposureBackupConnector:
		if len(entry.Exposure.ServiceIDs) != 0 || !entry.Secret && entry.Encryption != "age" ||
			entry.Source.Kind != SourceLiteral {
			return archiveError("Config Backup Connector exposure must be a protected literal without Service IDs")
		}
	case ExposureEdgeTunnel:
		if len(entry.Exposure.ServiceIDs) != 0 || entry.Metadata.Kind != MetadataEnvironment || !entry.Secret ||
			entry.Source.Kind != SourceLiteral {
			return archiveError(
				"Config Tunnel exposure must be a protected literal Environment variable without Service IDs",
			)
		}
	case ExposureAll:
		if len(entry.Exposure.ServiceIDs) != 0 {
			return archiveError("Config Entry all-services exposure carries service IDs")
		}
	case ExposureServices:
		if len(entry.Exposure.ServiceIDs) == 0 || len(entry.Exposure.ServiceIDs) > 128 {
			return archiveError("Config Entry services exposure is empty")
		}
		for index, serviceID := range entry.Exposure.ServiceIDs {
			if ids.Validate(ids.KindService, serviceID) != nil ||
				(index > 0 && entry.Exposure.ServiceIDs[index-1] >= serviceID) {
				return archiveError("Config Entry service exposure is invalid or unsorted")
			}
		}
	default:
		return archiveError("Config Entry exposure kind is invalid")
	}

	if entry.Source.Kind != SourceEntryReference && entry.Source.EntryRef != "" {
		return archiveError("Config source carries an unexpected Entry reference")
	}
	switch entry.Source.Kind {
	case SourceLiteral:
		if entry.Source.SecretReference != (SecretReference{}) ||
			entry.Source.Fact != (FactReference{}) {
			return archiveError("Config literal source is invalid")
		}
	case SourceSecretReference:
		if !entry.Secret || entry.Source.Fact != (FactReference{}) ||
			entry.Source.SecretReference.AuthoredKey == "" ||
			!utf8.ValidString(entry.Source.SecretReference.AuthoredKey) ||
			bytes.IndexByte([]byte(entry.Source.SecretReference.AuthoredKey), 0) >= 0 {
			return archiveError("Config secret-reference source is invalid")
		}
	case SourceFact:
		if entry.Source.SecretReference != (SecretReference{}) ||
			ids.Validate(ids.KindAttach, entry.Source.Fact.AttachID) != nil ||
			entry.Source.Fact.Fact == "" || !utf8.ValidString(entry.Source.Fact.Fact) ||
			bytes.IndexByte([]byte(entry.Source.Fact.Fact), 0) >= 0 {
			return archiveError("Config fact source is invalid")
		}
		if entry.Source.Fact.GrantAttachID != "" &&
			ids.Validate(ids.KindAttach, entry.Source.Fact.GrantAttachID) != nil {
			return archiveError("Config fact grant stable ID is invalid")
		}
	case SourceEntryReference:
		if entry.Metadata.Kind != MetadataEnvironment || !validEnvironmentKey(entry.Source.EntryRef) ||
			(entry.Exposure.Kind != ExposureAll && entry.Exposure.Kind != ExposureServices) ||
			entry.Source.SecretReference != (SecretReference{}) || entry.Source.Fact != (FactReference{}) ||
			entry.Value.SizeBytes != 0 || entry.Value.SHA256 != sha256.Sum256(nil) {
			return archiveError("Config alias source must select a literal Environment variable without its own value")
		}
	default:
		return archiveError("Config Entry source kind is invalid")
	}
	return nil
}

// ResolveAliasOrdinals binds each alias to its literal value in a catalog of
// individually validated Entries.
func ResolveAliasOrdinals(entries []Entry) (map[int]int, error) {
	variables := make(map[string]int)
	for index, entry := range entries {
		if entry.Metadata.Kind != MetadataEnvironment {
			continue
		}
		key := entry.Metadata.Environment.Key
		if _, exists := variables[key]; exists {
			variables[key] = -1
		} else {
			variables[key] = index
		}
	}
	aliases := make(map[int]int)
	for index, alias := range entries {
		if alias.Source.Kind != SourceEntryReference {
			continue
		}
		target, found := variables[alias.Source.EntryRef]
		if !found || target < 0 || alias.Metadata.Environment.Key == alias.Source.EntryRef {
			return nil, archiveError("Config alias source is missing or ambiguous")
		}
		source := entries[target]
		if source.Source.Kind != SourceLiteral ||
			source.Secret != alias.Secret || effectiveEncryption(source) != effectiveEncryption(alias) ||
			!allowsAliasExposure(source.Exposure, alias.Exposure) {
			return nil, archiveError("Config alias exceeds its source grant or changes its protection")
		}
		aliases[index] = target
	}
	return aliases, nil
}

func effectiveEncryption(entry Entry) string {
	if entry.Encryption != "" {
		return entry.Encryption
	}
	if entry.Secret {
		return "age"
	}
	return "none"
}

func allowsAliasExposure(source, alias Exposure) bool {
	if source.Kind == ExposureReferences || source.Kind == ExposureAll {
		return true
	}
	if source.Kind != ExposureServices || alias.Kind != ExposureServices {
		return false
	}
	for _, serviceID := range alias.ServiceIDs {
		if _, found := slices.BinarySearch(source.ServiceIDs, serviceID); !found {
			return false
		}
	}
	return true
}

func validEnvironmentKey(value string) bool {
	if len(value) == 0 || len(value) > 255 {
		return false
	}
	for index := 0; index < len(value); index++ {
		character := value[index]
		if index == 0 {
			if character != '_' && (character < 'A' || character > 'Z') &&
				(character < 'a' || character > 'z') {
				return false
			}
			continue
		}
		if character != '_' && (character < 'A' || character > 'Z') &&
			(character < 'a' || character > 'z') && (character < '0' || character > '9') {
			return false
		}
	}
	return true
}
