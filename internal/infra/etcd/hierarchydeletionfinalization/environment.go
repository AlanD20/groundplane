package hierarchydeletionfinalization

import (
	"context"
	blueprints "github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintsecretrefs"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	hierarchydeletion "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	groupstore "github.com/AlanD20/groundplane/internal/infra/etcd/releasegroups"
	routerecord "github.com/AlanD20/groundplane/internal/infra/etcd/routes"
	scriptrecord "github.com/AlanD20/groundplane/internal/infra/etcd/scripts"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *Preparer) prepareHierarchyDeletionReleaseGroupFinalizer(
	ctx context.Context,
	action hierarchydeletion.HierarchyDeletionAction,
) (Effects, error) {
	primary, err := repository.readHierarchyDeletionPrimary(
		ctx,
		groupstore.ReleaseGroupRecordKey(action.TargetID),
		action,
	)
	if err != nil {
		return Effects{}, err
	}
	defer clear(primary.Value)
	record, err := groupstore.DecodeReleaseGroupStored(primary.Value)
	if err != nil || record.ID != action.TargetID {
		return Effects{}, hierarchydeletion.CorruptHierarchyDeletion()
	}
	return repository.prepareHierarchyDeletionIndexedDelete(ctx, action, primary, []string{
		groupstore.ReleaseGroupOwnerKey(record.EnvironmentID, record.ID),
		groupstore.ReleaseGroupNameKey(record.EnvironmentID, record.Name),
	})
}

func (repository *Preparer) prepareHierarchyDeletionEnvironmentFinalizer(
	ctx context.Context,
	operation hierarchydeletion.HierarchyDeletionOperation,
	action hierarchydeletion.HierarchyDeletionAction,
) (Effects, error) {
	primary, err := repository.readHierarchyDeletionPrimary(
		ctx,
		hierarchyrecord.EnvironmentKey(action.TargetID),
		action,
	)
	if err != nil {
		return Effects{}, err
	}
	defer clear(primary.Value)
	record, err := hierarchyrecord.DecodeEnvironment(primary.Value)
	if err != nil || record.ID != action.TargetID {
		return Effects{}, hierarchydeletion.CorruptHierarchyDeletion()
	}
	indexes, err := repository.store.GetMany(ctx, etcdstore.GetManyRequest{Keys: []string{
		hierarchyrecord.EnvironmentNameKey(
			record.ProjectID,
			record.Name,
		), hierarchyrecord.EnvironmentOwnerKey(record.ProjectID, record.ID),
		blueprints.EnvironmentBlueprintHeadKey(
			record.ID,
		), projectionrecord.EnvironmentComposeProjectionStorageKey(record.ID),
		groupstore.ReleaseGroupCollectionEpochKey(record.ID),
		routerecord.RouterObservationKey(record.ID),
	}})
	if err != nil {
		return Effects{}, err
	}
	if indexes == nil || len(indexes.Values) != 6 || indexes.Values[0] == nil || indexes.Values[1] == nil ||
		string(indexes.Values[0].Value) != record.ID || string(indexes.Values[1].Value) != record.ID {
		if indexes != nil {
			etcdstore.ClearValues(indexes.Values)
		}
		return Effects{}, hierarchydeletion.CorruptHierarchyDeletion()
	}
	defer etcdstore.ClearValues(indexes.Values)
	credentials, err := blueprintsecretrefs.PrepareReplacement(ctx, repository.store,
		record.ID, record.ProjectID, nil, indexes.ReadRevision)
	if err != nil {
		return Effects{}, err
	}
	metadata, err := PrepareEnvironmentDeletionFinalization(
		ctx, repository.store, record.ID, operation.Tombstone.OperationID, indexes.ReadRevision,
	)
	if err != nil {
		return Effects{}, err
	}
	revisions, err := repository.store.Range(ctx, etcdstore.RangeRequest{
		Prefix: blueprints.EnvironmentBlueprintRevisionsPrefix(record.ID), Limit: 1, Revision: indexes.ReadRevision,
	})
	if err != nil {
		return Effects{}, err
	}
	if revisions == nil || revisions.ReadRevision != indexes.ReadRevision || len(revisions.Values) != 0 {
		if revisions != nil {
			etcdstore.ClearRangeValues(revisions.Values)
		}
		return Effects{}, errs.New(
			errs.KindStateConflict,
			"hierarchy deletion Environment retained Blueprint revisions",
		)
	}
	conditions := []etcdstore.Condition{
		{Key: primary.Key, ModRevision: primary.ModRevision},
		{Key: indexes.Values[0].Key, ModRevision: indexes.Values[0].ModRevision},
		{Key: indexes.Values[1].Key, ModRevision: indexes.Values[1].ModRevision},
		{Key: blueprints.EnvironmentBlueprintHeadKey(record.ID), ModRevision: etcdstore.RevisionOf(indexes.Values[2])},
		{
			Key:         projectionrecord.EnvironmentComposeProjectionStorageKey(record.ID),
			ModRevision: etcdstore.RevisionOf(indexes.Values[3]),
		},
		{
			Key:         groupstore.ReleaseGroupCollectionEpochKey(record.ID),
			ModRevision: etcdstore.RevisionOf(indexes.Values[4]),
		},
		{Key: routerecord.RouterObservationKey(record.ID), ModRevision: etcdstore.RevisionOf(indexes.Values[5])},
	}
	conditions = append(conditions, metadata.conditions...)
	conditions = append(conditions, credentials.Conditions...)
	mutations := []etcdstore.Mutation{
		{Type: etcdstore.MutationDelete, Key: blueprints.EnvironmentBlueprintHeadKey(record.ID)},
		{Type: etcdstore.MutationDelete, Key: projectionrecord.EnvironmentComposeProjectionStorageKey(record.ID)},
		{Type: etcdstore.MutationDelete, Key: groupstore.ReleaseGroupCollectionEpochKey(record.ID)},
		{Type: etcdstore.MutationDelete, Key: routerecord.RouterObservationKey(record.ID)},
		{Type: etcdstore.MutationDelete, Key: hierarchyrecord.EnvironmentNameKey(record.ProjectID, record.Name)},
		{Type: etcdstore.MutationDelete, Key: hierarchyrecord.EnvironmentOwnerKey(record.ProjectID, record.ID)},
		{Type: etcdstore.MutationDelete, Key: hierarchyrecord.EnvironmentKey(record.ID)},
		{Type: etcdstore.MutationDelete, Key: scriptrecord.ScriptSetEnvironmentPrefix(record.ID), Prefix: true},
		{Type: etcdstore.MutationDelete, Key: scriptrecord.ScriptEnvironmentLocatorPrefixFor(record.ID), Prefix: true},
	}
	mutations = append(mutations, metadata.mutations...)
	mutations = append(mutations, credentials.Mutations...)
	return Effects{
		fixedInputDigest: hierarchydeletion.HierarchyDeletionBytesDigest(
			primary.Value,
		), conditions: conditions, mutations: mutations,
	}, nil
}
