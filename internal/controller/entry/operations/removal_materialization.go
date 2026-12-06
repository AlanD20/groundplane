package operations

import (
	materializationrecord "github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	composeidentity "github.com/AlanD20/groundplane/internal/controller/composeidentity"
	composerender "github.com/AlanD20/groundplane/internal/controller/composerender"
	environmentfile "github.com/AlanD20/groundplane/internal/controller/environmentfile"
	entryrecord "github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"sort"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"

	"github.com/AlanD20/groundplane/internal/core"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func PlanEntryRemovals(
	environmentID string,
	removed []entryrecord.Record,
	next []entryrecord.Record,
	services []composeidentity.Resource,
) ([]composerender.EnvironmentEntryMaterialization, error) {
	nextFiles := make(map[string]struct{})
	nextScopes := make(map[string]struct{})
	for _, record := range next {
		if record.Entry.ExposesBackupConnector() {
			continue
		}
		if record.Entry.Kind == core.EntryKindFile {
			nextFiles[record.Entry.Path] = struct{}{}
			continue
		}
		if record.Entry.Kind == core.EntryKindEnv && !record.Entry.ExposesAll() {
			for _, scope := range record.Entry.ServiceExposure() {
				nextScopes[scope] = struct{}{}
			}
		}
	}
	serviceByName := make(map[string]composeidentity.Resource, len(services))
	for _, service := range services {
		serviceByName[service.Name] = service
	}
	seen := make(map[string]struct{})
	result := make([]composerender.EnvironmentEntryMaterialization, 0, len(removed))
	for _, record := range removed {
		entry := record.Entry
		if entry.ExposesBackupConnector() {
			continue
		}
		if entry.Kind == core.EntryKindFile {
			if _, retained := nextFiles[entry.Path]; retained {
				continue
			}
			if entry.UID == nil || entry.GID == nil {
				return nil, errs.New(errs.KindInternal, "removed Blueprint file Entry ownership is missing")
			}
			output := materializationrecord.OutputRemovePlainFile
			mode := entrymaterialization.ModeReadOnly
			if entry.Secret {
				output = materializationrecord.OutputRemoveSecretFile
				mode = entrymaterialization.ModePrivate
			}
			if _, duplicate := seen[entry.Path]; !duplicate {
				seen[entry.Path] = struct{}{}
				result = append(result, composerender.EnvironmentEntryMaterialization{
					Destination: entry.Path, OutputKind: output, UID: *entry.UID, GID: *entry.GID, Mode: mode,
					Source: materializationrecord.Source{Kind: materializationrecord.SourceRemoval},
				})
			}
			continue
		}
		if entry.Kind != core.EntryKindEnv || entry.ExposesAll() {
			continue
		}
		for _, scope := range entry.ServiceExposure() {
			if _, retained := nextScopes[scope]; retained {
				continue
			}
			destination := environmentfile.ServiceEnvFileName(environmentID, scope)
			if _, duplicate := seen[destination]; duplicate {
				continue
			}
			identity, found := serviceByName[scope]
			if !found {
				return nil, errs.New(errs.KindInternal, "removed Blueprint Entry exposure Service is missing")
			}
			seen[destination] = struct{}{}
			result = append(result, composerender.EnvironmentEntryMaterialization{
				Destination: destination, ServiceID: identity.ID, ServiceName: identity.Name,
				OutputKind: materializationrecord.OutputRemoveGeneratedEnv,
				Mode:       entrymaterialization.ModePrivate,
				Source:     materializationrecord.Source{Kind: materializationrecord.SourceRemoval},
			})
		}
	}
	sort.Slice(result, func(left, right int) bool { return result[left].Destination < result[right].Destination })
	return result, nil
}
