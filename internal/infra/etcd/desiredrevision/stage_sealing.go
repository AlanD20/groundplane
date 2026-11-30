package desiredrevision

import (
	"context"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	blueprints "github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *Repository) sealEnvironmentBlueprintStage(
	ctx context.Context,
	descriptor blueprints.EnvironmentBlueprintStageDescriptor,
	descriptorRevision int64,
	guards []etcdstore.Condition,
) (blueprints.EnvironmentBlueprintSeal, error) {
	seal := blueprints.EnvironmentBlueprintSealFromDescriptor(descriptor)
	if descriptor.State == blueprints.EnvironmentBlueprintStageSealed ||
		descriptor.State == blueprints.EnvironmentBlueprintStagePublished {
		return repository.requireEnvironmentBlueprintSeal(ctx, seal)
	}
	if descriptor.State != blueprints.EnvironmentBlueprintStageOpen ||
		descriptor.NextAuditChunk != descriptor.AuditChunks ||
		descriptor.NextProjectionChunk != descriptor.ProjectionChunks {
		return blueprints.EnvironmentBlueprintSeal{}, errs.New(
			errs.KindStateConflict,
			"Blueprint staging descriptor is not sealable",
		)
	}
	keys := blueprints.EnvironmentBlueprintChunkKeys(descriptor)
	chunks, err := repository.store.GetMany(ctx, etcdstore.GetManyRequest{Keys: keys})
	if err != nil {
		return blueprints.EnvironmentBlueprintSeal{}, err
	}
	if chunks == nil || len(chunks.Values) != len(keys) {
		return blueprints.EnvironmentBlueprintSeal{}, blueprints.CorruptEnvironmentBlueprintStage()
	}
	defer clearKeyValues(chunks.Values)
	conditions := make([]etcdstore.Condition, 0, len(keys)+2)
	for index, chunk := range chunks.Values {
		if chunk == nil || chunk.Key != keys[index] || chunk.ModRevision <= 0 {
			return blueprints.EnvironmentBlueprintSeal{}, blueprints.CorruptEnvironmentBlueprintStage()
		}
		conditions = append(conditions, etcdstore.Condition{Key: chunk.Key, ModRevision: chunk.ModRevision})
	}
	if err := blueprints.VerifyEnvironmentBlueprintChunks(descriptor, chunks.Values); err != nil {
		return blueprints.EnvironmentBlueprintSeal{}, err
	}
	descriptorKey := blueprints.EnvironmentBlueprintDescriptorKeyByID(descriptor.Claim.DescriptorID)
	rootKey := blueprints.EnvironmentBlueprintRootKey(descriptor.Claim.EnvironmentID, descriptor.Claim.RevisionID)
	conditions = append(conditions,
		etcdstore.Condition{Key: descriptorKey, ModRevision: descriptorRevision},
		etcdstore.Condition{Key: rootKey},
	)
	rootValue, err := blueprints.EncodeEnvironmentBlueprintSeal(seal)
	if err != nil {
		return blueprints.EnvironmentBlueprintSeal{}, err
	}
	defer clear(rootValue)
	sealed := descriptor
	sealed.State = blueprints.EnvironmentBlueprintStageSealed
	sealed.UpdatedAt = blueprints.NextBlueprintProgressTime(descriptor.UpdatedAt)
	descriptorValue, err := blueprints.EncodeEnvironmentBlueprintStageDescriptor(sealed)
	if err != nil {
		return blueprints.EnvironmentBlueprintSeal{}, err
	}
	defer clear(descriptorValue)
	mutations := []etcdstore.Mutation{
		{Type: etcdstore.MutationPut, Key: rootKey, Value: rootValue},
		{Type: etcdstore.MutationPut, Key: descriptorKey, Value: descriptorValue},
	}
	_, transaction, err := repository.stageTransaction(
		ctx,
		conditions,
		guards,
		mutations,
		57,
		blueprints.EnvironmentBlueprintSealTransactionBytes,
	)
	if err != nil {
		return blueprints.EnvironmentBlueprintSeal{}, err
	}
	if !transaction.Succeeded {
		return repository.requireEnvironmentBlueprintSeal(ctx, seal)
	}
	return seal, nil
}

func (repository *Repository) stageTransaction(
	ctx context.Context,
	native, guards []etcdstore.Condition,
	mutations []etcdstore.Mutation,
	operations, byteLimit int,
) ([]etcdstore.Condition, etcdstore.TransactionResult, error) {
	conditions, err := etcdstore.MergeExactGuards(native, guards)
	if err != nil {
		return nil, etcdstore.TransactionResult{}, err
	}
	if err := etcd.ValidateBlueprintTransaction(repository.store, conditions, mutations,
		operations+len(conditions)-len(native), byteLimit); err != nil {
		return nil, etcdstore.TransactionResult{}, err
	}
	result, err := repository.store.Transact(ctx, conditions, mutations)
	if err == nil && !result.Succeeded {
		err = etcdstore.CheckExactGuardFailure(conditions, guards, result.FailureReads)
	}
	if err != nil {
		clearKeyValues(result.FailureReads)
		return nil, etcdstore.TransactionResult{}, err
	}
	return conditions, result, nil
}

func (repository *Repository) requireEnvironmentBlueprintSeal(
	ctx context.Context,
	want blueprints.EnvironmentBlueprintSeal,
) (blueprints.EnvironmentBlueprintSeal, error) {
	result, err := repository.store.Get(
		ctx,
		blueprints.EnvironmentBlueprintRootKey(want.EnvironmentID, want.RevisionID),
	)
	if err != nil {
		return blueprints.EnvironmentBlueprintSeal{}, err
	}
	if result == nil || result.Entry == nil {
		return blueprints.EnvironmentBlueprintSeal{}, errs.New(
			errs.KindStateConflict,
			"Blueprint sealed root is unavailable",
		)
	}
	defer clear(result.Entry.Value)
	stored, err := blueprints.DecodeEnvironmentBlueprintSeal(result.Entry.Value)
	if err != nil || stored != want {
		return blueprints.EnvironmentBlueprintSeal{}, blueprints.CorruptEnvironmentBlueprintStage()
	}
	return stored, nil
}
