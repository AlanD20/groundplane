package previewruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
)

// ValidatePriorFiles checks the acknowledged files retained for rollback.
// A value rotation can retain the last applied encrypted generation of the
// same Entry. The pinned runtime configuration head owns its retention.
func ValidatePriorFiles(ctx context.Context, reader Reader, files []taskmaterialization.Record,
	environmentID, serviceID string, revision int64, desired []taskmaterialization.GeneratedEnvironmentEntryReference,
) error {
	canonical, scoped := false, false
	for _, file := range files {
		value := file.Source.GeneratedEnvironment
		if file.EnvironmentID != environmentID || file.Mode != uint32(entrymaterialization.ModePrivate) ||
			file.UID != 0 || file.GID != 0 {
			return unapprovedEntry()
		}
		switch file.Destination {
		case environmentfile.EnvFileName(environmentID):
			if canonical || file.ServiceID != "" || file.ServiceName != "" ||
				!isGeneratedEnvironment(file) || len(value.Values) != 0 {
				return unapprovedEntry()
			}
			canonical = true
		case environmentfile.ServiceEnvFileName(environmentID, ServiceName):
			if scoped || serviceID == "" || file.ServiceID != serviceID || file.ServiceName != ServiceName {
				return unapprovedEntry()
			}
			scoped = true
			if isRemovedEnvironment(file) {
				continue
			}
			if !isGeneratedEnvironment(file) || reader == nil {
				return unapprovedEntry()
			}
			if len(value.Values) == 0 || len(value.Values) > len(desired) {
				return unapprovedEntry()
			}
			keys := make([]string, 0, len(value.Values))
			last := ""
			for _, previous := range value.Values {
				exactEntry := slices.ContainsFunc(
					desired,
					func(current taskmaterialization.GeneratedEnvironmentEntryReference) bool {
						return current.Name == previous.Name && current.Value.EntryID == previous.Value.EntryID
					},
				)
				if previous.Name <= last || previous.Secret != nil ||
					previous.Value.Storage != taskmaterialization.EntryValueStorageSecret || !exactEntry {
					return unapprovedEntry()
				}
				last = previous.Name
				keys = append(keys, entryvalues.SecretKey(previous.Value.EntryID, previous.Value.ValueGenerationID))
			}
			if _, err := readEncryptedGenerations(ctx, reader, environmentID, revision, value.Values, keys); err != nil {
				return err
			}
		default:
			return unapprovedEntry()
		}
	}
	if scoped && !canonical {
		return unapprovedEntry()
	}
	return nil
}

func isGeneratedEnvironment(file taskmaterialization.Record) bool {
	value := file.Source.GeneratedEnvironment
	return file.OutputKind == taskmaterialization.OutputGeneratedEnvironment &&
		file.Source.Kind == taskmaterialization.SourceGeneratedEnvironment && value != nil && value.FormatVersion == 1
}

func isRemovedEnvironment(file taskmaterialization.Record) bool {
	empty := sha256.Sum256(nil)
	return file.OutputKind == taskmaterialization.OutputRemoveGeneratedEnv &&
		file.Source == (taskmaterialization.Source{Kind: taskmaterialization.SourceRemoval}) &&
		file.Length == 0 && file.SHA256 == hex.EncodeToString(empty[:])
}
