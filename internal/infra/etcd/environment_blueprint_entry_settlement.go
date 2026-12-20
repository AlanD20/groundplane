package etcd

import (
	"bytes"
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BlueprintEntrySettlement carries the resolved value and metadata for exactly
// one ready Entry unit. The repository rederives metadata from immutable
// authored input before committing the value and its Controller receipt.
type BlueprintEntrySettlement struct {
	Work       workqueue.View
	Unit       blueprintunits.Unit
	Entry      entries.Record
	Generation entries.EntryValueGeneration
	At         time.Time
}

func (repository *EnvironmentBlueprintRepository) PrepareBlueprintEntrySettlement(
	ctx context.Context, input BlueprintEntrySettlement,
) (workqueue.Change, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return workqueue.Change{}, err
	}
	parent, record := input.Work.Task.Task, input.Entry
	if repository == nil || repository.HierarchyRepository == nil ||
		parent.Validate() != nil || parent.Action != workexecution.ActionApply ||
		input.Work.ReadRevision <= 0 || parent.Scope.EnvironmentID != record.EnvironmentID ||
		input.Unit.Target != (blueprintunits.ResourceKey{Kind: ids.KindEnvEntry, ID: record.Entry.ID}) {
		return workqueue.Change{}, errs.New(errs.KindValidationFailed, "Blueprint Entry settlement identity is invalid")
	}
	ledger, err := blueprintunits.NewRepository(repository.store)
	if err != nil {
		return workqueue.Change{}, err
	}
	snapshot, err := ledger.LoadAtRevision(ctx, record.EnvironmentID, input.Work.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if snapshot.HeadTaskID != parent.ID {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry parent is no longer current")
	}
	claim, err := blueprintunits.PrepareEntryWorkSettlement(
		snapshot, input.Work, input.Unit, record.CurrentValueGenerationID, input.At,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(claim.Mutations)
	entryValue, err := entries.EncodeRecord(record)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(entryValue)
	hasGeneration := record.Entry.Source.Kind != core.SourceEntryRef
	var generationKey string
	if hasGeneration {
		generationKey = entryvalues.PlainKey(record.Entry.ID, record.CurrentValueGenerationID)
		if record.Entry.Encrypted() {
			generationKey = entryvalues.SecretKey(record.Entry.ID, record.CurrentValueGenerationID)
		}
	} else if input.Generation.Plain != nil || input.Generation.Secret != nil {
		return workqueue.Change{}, errs.New(errs.KindValidationFailed, "Blueprint Entry alias cannot store a value")
	}

	parentKey := workqueue.TaskKey(parent.ID)
	workKey := workqueue.ItemKey(input.Work.Item.Item.ID)
	rootKey := blueprints.EnvironmentBlueprintRootKey(record.EnvironmentID, parent.ID)
	identitiesKey := blueprints.EnvironmentBlueprintOwnedIdentitiesKey(record.EnvironmentID, parent.ID)
	entryKey := entries.RecordKey(record.Entry.ID)
	ownerKey := entries.EntryOwnerKey(record.EnvironmentID, record.Entry.ID)
	bindingKey := entries.BlueprintEntryEnvironmentPrefix + record.Entry.ID
	keys := []string{parentKey, workKey, rootKey, identitiesKey, entryKey, ownerKey,
		bindingKey,
		deletions.TombstoneKey(string(deletions.DeletionTargetEntry), record.Entry.ID)}
	if hasGeneration {
		keys = append(keys, generationKey)
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: snapshot.ReadRevision})
	if err != nil {
		return workqueue.Change{}, err
	}
	if read == nil || read.ReadRevision != snapshot.ReadRevision || len(read.Values) != len(keys) {
		return workqueue.Change{}, errs.New(errs.KindInternal, "Blueprint Entry settlement evidence is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	for index, value := range read.Values {
		if value != nil && value.Key != keys[index] {
			return workqueue.Change{}, errs.New(errs.KindInternal, "Blueprint Entry settlement evidence is corrupt")
		}
	}
	if read.Values[0] == nil || read.Values[1] == nil || read.Values[2] == nil || read.Values[3] == nil {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry parent authority is unavailable")
	}
	if read.Values[0].ModRevision != input.Work.Task.Revision ||
		read.Values[1].ModRevision != input.Work.Item.Revision {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry work changed")
	}
	desiredInput, desiredFound, desiredErr := blueprints.ReadDesiredInputRevision(
		ctx, repository.store, record.EnvironmentID, parent.ID, snapshot.ReadRevision,
	)
	desired := desiredInput.Record
	owned, ownedErr := environmentprojection.DecodeEnvironmentOwnedIdentities(read.Values[3].Value)
	if desiredErr != nil || !desiredFound || desiredInput.Revision != read.Values[2].ModRevision ||
		ownedErr != nil || desired.EnvironmentID != record.EnvironmentID ||
		desired.RevisionID != parent.ID || owned.EnvironmentID != record.EnvironmentID ||
		owned.RevisionID != parent.ID || desired.RenderGeneration != owned.RenderGeneration {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry authored input changed")
	}
	expected, err := environmentprojection.AuthoredEntryRecords(desired, owned)
	if err != nil {
		return workqueue.Change{}, err
	}
	matched := false
	for _, candidate := range expected {
		if candidate.Entry.ID == record.Entry.ID {
			matched = entries.EqualRecord(candidate, record)
			break
		}
	}
	if !matched || read.Values[7] != nil {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Blueprint Entry metadata differs from authored input or was removed",
		)
	}
	var storedGeneration *keyvalue.KeyValue
	if hasGeneration {
		storedGeneration = read.Values[8]
	}
	binding := read.Values[6]
	entryRevision, ownerRevision := int64(0), int64(0)
	if read.Values[4] != nil {
		current, err := entries.DecodeRecord(read.Values[4].Value)
		if err != nil || current.EnvironmentID != record.EnvironmentID ||
			current.Entry.ID != record.Entry.ID ||
			read.Values[5] == nil || string(read.Values[5].Value) != record.Entry.ID {
			return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry current owner changed")
		}
		adopted := current
		adopted.BlueprintKey = record.BlueprintKey
		identity := adopted
		identity.CurrentValueGenerationID = record.CurrentValueGenerationID
		identity.Entry.Source, identity.Entry.Exposure = record.Entry.Source, record.Entry.Exposure
		identity.Entry.Encryption = record.Entry.Encryption
		if !entries.EqualRecord(identity, record) {
			return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry immutable identity changed")
		}
		if hasGeneration && current.CurrentValueGenerationID == record.CurrentValueGenerationID &&
			storedGeneration == nil {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"Blueprint Entry selected value generation disappeared",
			)
		}
		if current.Entry.ValueMetadataProtected() && current.Entry.Source.Kind == core.SourceLiteral &&
			record.Entry.ValueMetadataProtected() && record.Entry.Source.Kind == core.SourceLiteral {
			if current.Entry.Encrypted() != record.Entry.Encrypted() {
				return workqueue.Change{}, errs.New(
					errs.KindStateConflict,
					"Blueprint Entry reused generation changed encryption storage",
				)
			}
			// A key-only declaration may narrow or expand exposure and may make
			// an equivalent legacy storage default explicit without replacing the
			// selected protected bytes. All other metadata remains compared below.
			adopted.Entry.Exposure = record.Entry.Exposure
			adopted.Entry.Encryption = record.Entry.Encryption
		}
		if hasGeneration && current.CurrentValueGenerationID == record.CurrentValueGenerationID &&
			!entries.EqualRecord(adopted, record) {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"Blueprint Entry reused generation changed its desired metadata",
			)
		}
		entryRevision, ownerRevision = read.Values[4].ModRevision, read.Values[5].ModRevision
	} else if read.Values[5] != nil {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry owner index is occupied")
	}
	if binding != nil && string(binding.Value) != record.EnvironmentID {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Blueprint Entry lookup belongs to another Environment",
		)
	}
	var generationValue []byte
	if hasGeneration && storedGeneration == nil {
		preparedKey, value, err := entries.PrepareEntryGeneration(record, input.Generation)
		if err != nil || preparedKey != generationKey {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"Blueprint Entry new value generation is invalid",
			)
		}
		generationValue = value
	} else if hasGeneration {
		// The immutable authored identity above selects the value generation.
		// Flat Entry rows may lag a completed metadata edit and cannot override
		// that selection. Require its scoped lookup and validate the immutable
		// generation itself rather than treating a lagging row as corruption.
		if binding == nil {
			return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry selected generation has no authored binding")
		}
		if record.Entry.Encrypted() {
			generation, err := entryvalues.DecodeSecret(storedGeneration.Value)
			if err != nil || generation.EnvironmentID != record.EnvironmentID ||
				generation.EntryID != record.Entry.ID || generation.GenerationID != record.CurrentValueGenerationID {
				clear(generation.Ciphertext)
				return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry reused secret generation is invalid")
			}
			clear(generation.Ciphertext)
		} else {
			generation, err := entryvalues.DecodePlain(storedGeneration.Value)
			if err != nil || generation.EnvironmentID != record.EnvironmentID ||
				generation.EntryID != record.Entry.ID || generation.GenerationID != record.CurrentValueGenerationID ||
				(record.Entry.Source.Kind == core.SourceLiteral && !record.Entry.ValueMetadataProtected() &&
					!bytes.Equal(generation.Content, []byte(record.Entry.Source.Literal))) {
				clear(generation.Content)
				return workqueue.Change{}, errs.New(errs.KindStateConflict, "Blueprint Entry reused plain generation is invalid")
			}
			clear(generation.Content)
		}
	}
	defer clear(generationValue)
	fence, err := environmentfence.LoadOrdinary(ctx, repository.store, record.EnvironmentID, snapshot.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	epochMutation, err := fence.EpochRewriteMutation()
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(epochMutation.Value)
	conditions := append(claim.Conditions,
		keyvalue.Condition{Key: parentKey, ModRevision: read.Values[0].ModRevision},
		keyvalue.Condition{Key: workKey, ModRevision: read.Values[1].ModRevision},
		keyvalue.Condition{Key: rootKey, ModRevision: read.Values[2].ModRevision},
		keyvalue.Condition{Key: identitiesKey, ModRevision: read.Values[3].ModRevision},
		keyvalue.Condition{Key: entryKey, ModRevision: entryRevision},
		keyvalue.Condition{Key: ownerKey, ModRevision: ownerRevision},
		keyvalue.Condition{Key: bindingKey, ModRevision: revisionOf(binding)},
		keyvalue.Condition{Key: keys[7]},
	)
	if hasGeneration {
		conditions = append(
			conditions,
			keyvalue.Condition{Key: generationKey, ModRevision: revisionOf(storedGeneration)},
		)
	}
	conditions = append(conditions, fence.TransactionConditions()...)
	mutations := append(claim.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: entryKey, Value: entryValue},
		epochMutation,
	)
	if generationValue != nil {
		mutations = append(
			mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: generationKey, Value: generationValue},
		)
	}
	if entryRevision == 0 {
		mutations = append(
			mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: ownerKey, Value: []byte(record.Entry.ID)},
		)
	}
	if binding == nil {
		mutations = append(
			mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: bindingKey, Value: []byte(record.EnvironmentID)},
		)
	}
	// Prepared values outlive this call; all temporary secret buffers are cleared
	// by the existing defers. The transaction owner clears these owned copies.
	ownedMutations := make([]keyvalue.Mutation, len(mutations))
	for index, mutation := range mutations {
		ownedMutations[index] = mutation
		ownedMutations[index].Value = bytes.Clone(mutation.Value)
	}
	return workqueue.Change{Conditions: conditions, Mutations: ownedMutations}, nil
}

func revisionOf(value *keyvalue.KeyValue) int64 {
	if value == nil {
		return 0
	}
	return value.ModRevision
}
