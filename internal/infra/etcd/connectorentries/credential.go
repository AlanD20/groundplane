package connectorentries

import (
	"context"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type EntryCredentialReader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

type EntryCredentialReadFunc func(context.Context, []string, int64) (*keyvalue.GetManyResult, error)

func (read EntryCredentialReadFunc) GetMany(
	ctx context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	return read(ctx, request.Keys, request.Revision)
}

// EntryCredentialEvidence owns the selected value bytes. Callers must Clear it.
type EntryCredentialEvidence struct {
	Record       entries.Record
	Value        *keyvalue.KeyValue
	Conditions   []keyvalue.Condition
	ReadRevision int64
}

func (evidence *EntryCredentialEvidence) Clear() {
	if evidence.Value != nil {
		clear(evidence.Value.Value)
		evidence.Value = nil
	}
}

func (evidence EntryCredentialEvidence) Generation() *agentpb.BackupConnectorEntryGeneration {
	return &agentpb.BackupConnectorEntryGeneration{
		EntryId: evidence.Record.Entry.ID, GenerationId: evidence.Record.CurrentValueGenerationID,
		Encrypted: evidence.Record.Entry.Encrypted(),
	}
}

func (evidence EntryCredentialEvidence) Authority() *agentpb.RevisionDigest {
	digest := sha256.Sum256(evidence.Value.Value)
	return &agentpb.RevisionDigest{ModRevision: evidence.Value.ModRevision, Sha256: digest[:]}
}

// ReadEntryCredential follows the owning Environment's desired head instead
// of the flat Entry record, which can lag an accepted Blueprint.
func ReadEntryCredential(ctx context.Context, store EntryCredentialReader,
	environmentID, entryID string, revision int64,
) (EntryCredentialEvidence, error) {
	evidence, err := ReadEntryCredentialDeclaration(ctx, store, environmentID, entryID, revision)
	if err != nil {
		return EntryCredentialEvidence{}, err
	}
	evidence.Value, err = ReadEntryCredentialGeneration(ctx, store, environmentID,
		evidence.Generation(), evidence.ReadRevision)
	if err != nil {
		return EntryCredentialEvidence{}, err
	}
	evidence.Conditions = append(evidence.Conditions,
		keyvalue.Condition{Key: evidence.Value.Key, ModRevision: evidence.Value.ModRevision})
	return evidence, nil
}

// ReadEntryCredentialDeclaration validates a reference without loading a
// value, so a Connector can be configured against an empty placeholder.
func ReadEntryCredentialDeclaration(ctx context.Context, store EntryCredentialReader,
	environmentID, entryID string, revision int64,
) (EntryCredentialEvidence, error) {
	if ids.Validate(ids.KindEnvEntry, entryID) != nil {
		return EntryCredentialEvidence{}, errs.New(
			errs.KindValidationFailed,
			"Connector credential Entry ID is invalid",
		)
	}
	desired, found, err := blueprints.ReadCurrentDesiredInput(ctx, store, environmentID, revision)
	if err != nil {
		return EntryCredentialEvidence{}, err
	}
	if !found {
		return EntryCredentialEvidence{}, connectorEntryNotFound()
	}
	owned, found, err := blueprints.ReadOwnedIdentitiesRevision(ctx, store, environmentID,
		desired.Record.RevisionID, desired.ReadRevision)
	if err != nil {
		return EntryCredentialEvidence{}, err
	}
	if !found {
		return EntryCredentialEvidence{}, connectorEntryNotFound()
	}
	records, err := environmentprojection.AuthoredEntryRecords(desired.Record, owned.Record)
	if err != nil {
		return EntryCredentialEvidence{}, err
	}
	for _, record := range records {
		entry := record.Entry
		if entry.ID != entryID {
			continue
		}
		if !entry.ExposesBackupConnector() || !entry.ValueMetadataProtected() ||
			entry.Source.Kind != core.SourceLiteral {
			return EntryCredentialEvidence{}, errs.New(errs.KindValidationFailed,
				"Connector credential must select a protected literal Entry granted only to backup connectors")
		}
		deletionKey := deletions.TombstoneKey(string(deletions.DeletionTargetEntry), entryID)
		fence, err := store.GetMany(ctx, keyvalue.GetManyRequest{
			Keys: []string{deletionKey}, Revision: desired.ReadRevision,
		})
		if err != nil {
			return EntryCredentialEvidence{}, err
		}
		if fence == nil || fence.ReadRevision != desired.ReadRevision || len(fence.Values) != 1 {
			return EntryCredentialEvidence{}, errs.New(
				errs.KindInternal,
				"Connector credential Entry deletion fence read is invalid",
			)
		}
		defer keyvalue.ClearValues(fence.Values)
		if fence.Values[0] != nil {
			return EntryCredentialEvidence{}, errs.New(
				errs.KindResourceInUse,
				"Connector credential Entry deletion is in progress",
			)
		}
		return EntryCredentialEvidence{
			Record: record, ReadRevision: desired.ReadRevision,
			Conditions: []keyvalue.Condition{
				{Key: blueprints.EnvironmentBlueprintHeadKey(environmentID), ModRevision: desired.Revision},
				{Key: deletionKey},
			},
		}, nil
	}
	return EntryCredentialEvidence{}, connectorEntryNotFound()
}

// ReadEntryCredentialGeneration reads only the captured generation. It never
// consults the mutable desired head and never substitutes another value.
func ReadEntryCredentialGeneration(ctx context.Context, store EntryCredentialReader,
	environmentID string, generation *agentpb.BackupConnectorEntryGeneration, revision int64,
) (*keyvalue.KeyValue, error) {
	if revision <= 0 || ids.Validate(ids.KindEnvironment, environmentID) != nil ||
		ids.Validate(ids.KindEnvEntry, generation.GetEntryId()) != nil ||
		ids.Validate(ids.KindConfig, generation.GetGenerationId()) != nil {
		return nil, errs.New(errs.KindValidationFailed, "Connector credential Entry generation is invalid")
	}
	entryID, generationID := generation.GetEntryId(), generation.GetGenerationId()
	key := entryvalues.PlainKey(entryID, generationID)
	if generation.GetEncrypted() {
		key = entryvalues.SecretKey(entryID, generationID)
	}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		if read != nil {
			keyvalue.ClearValues(read.Values)
		}
		return nil, errs.New(errs.KindInternal, "Connector credential Entry generation read is invalid")
	}
	value := read.Values[0]
	if value == nil {
		return nil, errs.New(errs.KindStateConflict, "Connector credential Entry generation is unavailable")
	}
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision {
		clear(value.Value)
		return nil, errs.New(errs.KindInternal, "Connector credential Entry generation evidence is invalid")
	}
	var matches bool
	if generation.GetEncrypted() {
		record, decodeErr := entryvalues.DecodeSecret(value.Value)
		clear(record.Ciphertext)
		matches = decodeErr == nil && record.EnvironmentID == environmentID &&
			record.EntryID == entryID && record.GenerationID == generationID
	} else {
		record, decodeErr := entryvalues.DecodePlain(value.Value)
		clear(record.Content)
		matches = decodeErr == nil && record.EnvironmentID == environmentID &&
			record.EntryID == entryID && record.GenerationID == generationID
	}
	if !matches {
		clear(value.Value)
		return nil, errs.New(errs.KindInternal, "Connector credential Entry generation is corrupt")
	}
	return value, nil
}

func connectorEntryNotFound() error {
	return errs.New(errs.KindEntryNotFound, "Connector credential Entry was not found in the Environment")
}
