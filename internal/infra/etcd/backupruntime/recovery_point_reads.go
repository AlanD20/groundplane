package backupruntime

import (
	"context"
	"github.com/AlanD20/groundplane/internal/common/ids"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *Reader) GetBackupRecoveryPoint(
	ctx context.Context,
	recoveryPointID string,
) (etcdstore.Versioned[BackupRecoveryPointRecord], error) {
	if err := recordcodec.ValidateID(ids.KindRecoveryPoint, recoveryPointID); err != nil {
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, err
	}
	record, found, err := getOptionalBackupRuntimeRecord(
		ctx,
		repository.store,
		BackupRecoveryPointKey(recoveryPointID),
		recoveryPointID,
		DecodeBackupRecoveryPointRecord,
		func(point BackupRecoveryPointRecord) string { return point.ID },
	)
	if err != nil {
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, err
	}
	if !found {
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, errs.New(
			errs.KindRecoveryPointNotFound,
			"recovery point was not found",
		)
	}
	environmentIndex, err := BackupRecoveryPointEnvironmentIndexKey(
		record.Record.EnvironmentID,
		recoveryPointID,
	)
	if err != nil {
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
	}
	sourceIndex, err := BackupRecoveryPointSourceIndexKey(record.Record.SourceID, recoveryPointID)
	if err != nil {
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
	}
	connectorIndex, err := BackupRecoveryPointConnectorIndexKey(
		record.Record.ConnectorID,
		recoveryPointID,
	)
	if err != nil {
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
	}
	authority, err := repository.store.GetMany(ctx, etcdstore.GetManyRequest{
		Keys: []string{
			BackupRecoveryPointKey(recoveryPointID),
			BackupRecoveryPointPruneKey(recoveryPointID),
			environmentIndex,
			sourceIndex,
			connectorIndex,
			BackupRecoveryPointCaptureKey(recoveryPointID),
		},
		Revision: record.ReadRevision,
	})
	if err != nil {
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, err
	}
	if authority == nil || authority.ReadRevision != record.ReadRevision ||
		len(authority.Values) != 6 ||
		authority.Values[0] == nil ||
		authority.Values[0].Version != 1 ||
		authority.Values[0].ModRevision != record.Revision ||
		authority.Values[2] == nil || authority.Values[3] == nil || authority.Values[4] == nil {
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
	}
	defer etcdstore.ClearValues(authority.Values)
	for index, expectedKey := range []string{environmentIndex, sourceIndex, connectorIndex} {
		value := authority.Values[index+2]
		if value.Key != expectedKey || value.Version != 1 || value.ModRevision != record.Revision ||
			string(value.Value) != recoveryPointID {
			return etcdstore.Versioned[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
		}
	}
	if authority.Values[1] != nil {
		prune, decodeErr := DecodeBackupRecoveryPointPruneRecord(authority.Values[1].Value)
		if decodeErr != nil || prune.Point != record.Record.BackupRecoveryPointSnapshot ||
			prune.State == BackupPruneVerifiedAbsent {
			return etcdstore.Versioned[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
		}
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, errs.New(
			errs.KindRecoveryPointNotFound,
			"recovery point was not found",
		)
	}
	record.Record.Capture, err = readRecoveryPointCapture(authority.Values[5], record.Revision)
	if err != nil {
		return etcdstore.Versioned[BackupRecoveryPointRecord]{}, err
	}
	return record, nil
}

func (repository *Reader) ListBackupRecoveryPointsByEnvironment(
	ctx context.Context,
	environmentID string,
	request BackupRuntimeListRequest,
) (BackupRuntimePage[BackupRecoveryPointRecord], error) {
	return repository.listBackupRecoveryPointsByEnvironment(ctx, environmentID, request, nil)
}

func (repository *Reader) listBackupRecoveryPointsByEnvironment(
	ctx context.Context,
	environmentID string,
	request BackupRuntimeListRequest,
	accept func(BackupRecoveryPointRecord) bool,
) (BackupRuntimePage[BackupRecoveryPointRecord], error) {
	if err := recordcodec.ValidateID(ids.KindEnvironment, environmentID); err != nil {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, err
	}
	return repository.listBackupRecoveryPoints(
		ctx,
		BackupRecoveryPointEnvironmentPrefix+environmentID+"/",
		request,
		func(point BackupRecoveryPointRecord) bool {
			return point.EnvironmentID == environmentID && (accept == nil || accept(point))
		},
		func(point BackupRecoveryPointRecord) (string, error) {
			return BackupRecoveryPointEnvironmentIndexKey(environmentID, point.ID)
		},
	)
}

// ListVerifiedRecoveryPointsByEnvironment keeps every storage-layout detail
// inside the repository while preserving the verified-only fixed revision.
type backupRecoveryPointPageReader func(
	context.Context,
	string,
	BackupRuntimeListRequest,
) (BackupRuntimePage[BackupRecoveryPointRecord], error)

func (repository *Reader) ListVerifiedRecoveryPointsByEnvironment(
	ctx context.Context,
	environmentID string,
	request BackupRecoveryPointPageRequest,
) (BackupRecoveryPointPage, error) {
	return collectVerifiedRecoveryPointPage(
		ctx,
		environmentID,
		request,
		func(ctx context.Context, id string, request BackupRuntimeListRequest) (BackupRuntimePage[BackupRecoveryPointRecord], error) {
			return repository.listBackupRecoveryPointsByEnvironment(
				ctx,
				id,
				request,
				func(point BackupRecoveryPointRecord) bool {
					return point.SourceKind != BackupRuntimeSourceInstance
				},
			)
		},
	)
}

// BackingRecoveryPointScope is resolved from the Backing owner and source
// catalog at the same fixed revision as the page. A scope without a source
// admits an empty collection only.
type BackingRecoveryPointScope struct {
	ProjectID     string
	EnvironmentID string
	ServiceID     string
	SourceID      string
	Format        BackupRuntimeFormat
}

func (repository *Reader) ListVerifiedRecoveryPointsForBackingService(
	ctx context.Context,
	scope BackingRecoveryPointScope,
	request BackupRecoveryPointPageRequest,
) (BackupRecoveryPointPage, error) {
	if request.Revision <= 0 || recordcodec.ValidateID(ids.KindProject, scope.ProjectID) != nil ||
		recordcodec.ValidateID(ids.KindEnvironment, scope.EnvironmentID) != nil ||
		recordcodec.ValidateID(ids.KindService, scope.ServiceID) != nil ||
		(scope.SourceID != "" && recordcodec.ValidateID(ids.KindBackupSource, scope.SourceID) != nil) ||
		(scope.Format != BackupRuntimeFormatPostgresInstance && scope.Format != BackupRuntimeFormatMySQLInstance) {
		return BackupRecoveryPointPage{}, errs.New(
			errs.KindValidationFailed,
			"Backing Service recovery point scope is invalid",
		)
	}
	return collectVerifiedRecoveryPointPage(
		ctx,
		scope.EnvironmentID,
		request,
		func(ctx context.Context, id string, request BackupRuntimeListRequest) (BackupRuntimePage[BackupRecoveryPointRecord], error) {
			return repository.listBackupRecoveryPointsByEnvironment(
				ctx,
				id,
				request,
				func(point BackupRecoveryPointRecord) bool {
					return point.SourceKind == BackupRuntimeSourceInstance &&
						point.Instance.BackingProjectID == scope.ProjectID &&
						point.TargetID == scope.ServiceID &&
						point.SourceID == scope.SourceID &&
						point.SourceFormat == scope.Format
				},
			)
		},
	)
}

func collectVerifiedRecoveryPointPage(
	ctx context.Context,
	environmentID string,
	request BackupRecoveryPointPageRequest,
	read backupRecoveryPointPageReader,
) (BackupRecoveryPointPage, error) {
	storageRequest := BackupRuntimeListRequest{Limit: request.Limit, Revision: request.Revision}
	if request.AfterID != "" {
		boundary, err := BackupRecoveryPointEnvironmentIndexKey(environmentID, request.AfterID)
		if err != nil {
			return BackupRecoveryPointPage{}, err
		}
		storageRequest.StartExclusive = boundary
	}

	result := BackupRecoveryPointPage{}
	for {
		storageRequest.Limit = request.Limit - len(result.Items)
		page, err := read(ctx, environmentID, storageRequest)
		if err != nil {
			return BackupRecoveryPointPage{}, err
		}
		if page.Revision <= 0 || (request.Revision > 0 && page.Revision != request.Revision) {
			return BackupRecoveryPointPage{}, errs.New(
				errs.KindInternal,
				"recovery point list returned no fixed revision",
			)
		}
		if result.Revision == 0 {
			result.Revision = page.Revision
		} else if page.Revision != result.Revision {
			return BackupRecoveryPointPage{}, errs.New(
				errs.KindInternal,
				"recovery point list changed fixed revision",
			)
		}
		if len(page.Items) > storageRequest.Limit {
			return BackupRecoveryPointPage{}, errs.New(
				errs.KindInternal,
				"recovery point list exceeded the visible page limit",
			)
		}
		result.Items = append(result.Items, page.Items...)
		if len(result.Items) == request.Limit || page.Next == "" {
			if page.Next != "" {
				result.NextID, err = BackupRecoveryPointIDFromEnvironmentIndexKey(environmentID, page.Next)
				if err != nil {
					return BackupRecoveryPointPage{}, err
				}
			}
			return result, nil
		}
		if page.Next == storageRequest.StartExclusive {
			return BackupRecoveryPointPage{}, errs.New(
				errs.KindInternal,
				"recovery point list boundary did not advance",
			)
		}
		storageRequest.StartExclusive = page.Next
		storageRequest.Revision = result.Revision
	}
}

func (repository *Reader) ListBackupRecoveryPointsBySource(
	ctx context.Context,
	sourceID string,
	request BackupRuntimeListRequest,
) (BackupRuntimePage[BackupRecoveryPointRecord], error) {
	if err := recordcodec.ValidateID(ids.KindBackupSource, sourceID); err != nil {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, err
	}
	return repository.listBackupRecoveryPoints(
		ctx,
		BackupRecoveryPointSourcePrefix+sourceID+"/",
		request,
		func(point BackupRecoveryPointRecord) bool { return point.SourceID == sourceID },
		func(point BackupRecoveryPointRecord) (string, error) {
			return BackupRecoveryPointSourceIndexKey(sourceID, point.ID)
		},
	)
}

func (repository *Reader) ListBackupRecoveryPointsByConnector(
	ctx context.Context,
	connectorID string,
	request BackupRuntimeListRequest,
) (BackupRuntimePage[BackupRecoveryPointRecord], error) {
	if err := recordcodec.ValidateID(ids.KindConnector, connectorID); err != nil {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, err
	}
	return repository.listBackupRecoveryPoints(
		ctx,
		BackupRecoveryPointConnectorPrefix+connectorID+"/",
		request,
		func(point BackupRecoveryPointRecord) bool { return point.ConnectorID == connectorID },
		func(point BackupRecoveryPointRecord) (string, error) {
			return BackupRecoveryPointConnectorIndexKey(connectorID, point.ID)
		},
	)
}

func (repository *Reader) listBackupRecoveryPoints(
	ctx context.Context,
	prefix string,
	request BackupRuntimeListRequest,
	belongs func(BackupRecoveryPointRecord) bool,
	indexKey func(BackupRecoveryPointRecord) (string, error),
) (BackupRuntimePage[BackupRecoveryPointRecord], error) {
	if err := ValidateBackupRuntimeListRequest(prefix, request); err != nil {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, err
	}
	index, err := repository.store.Range(ctx, etcdstore.RangeRequest{
		Prefix: prefix, StartExclusive: request.StartExclusive,
		Limit: int64(request.Limit), Revision: request.Revision,
	})
	if err != nil {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, err
	}
	if index == nil || index.ReadRevision <= 0 {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, errs.New(
			errs.KindInternal,
			"recovery point index page is incomplete",
		)
	}
	defer etcdstore.ClearRangeValues(index.Values)
	keys := make([]string, 0, len(index.Values)*2)
	pointIDs := make([]string, len(index.Values))
	for position, item := range index.Values {
		pointID := string(item.Value)
		if recordcodec.ValidateID(ids.KindRecoveryPoint, pointID) != nil {
			return BackupRuntimePage[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
		}
		keys = append(keys, BackupRecoveryPointKey(pointID), BackupRecoveryPointPruneKey(pointID))
		pointIDs[position] = pointID
	}
	page := BackupRuntimePage[BackupRecoveryPointRecord]{Revision: index.ReadRevision}
	if len(keys) == 0 {
		return page, nil
	}
	points, err := repository.ReadRecoveryPointPageChunks(ctx, keys, index.ReadRevision)
	if err != nil {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, err
	}
	if points == nil || points.ReadRevision != index.ReadRevision ||
		len(points.Values) != len(keys) {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, errs.New(
			errs.KindInternal,
			"recovery point fixed-revision page is incomplete",
		)
	}
	defer etcdstore.ClearValues(points.Values)
	records := make([]BackupRecoveryPointRecord, len(pointIDs))
	visible := make([]bool, len(pointIDs))
	companionKeys := make([]string, 0, len(pointIDs)*4)
	for position, pointID := range pointIDs {
		item := points.Values[position*2]
		if item == nil {
			return BackupRuntimePage[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
		}
		point, decodeErr := DecodeBackupRecoveryPointRecord(item.Value)
		if decodeErr != nil || point.ID != pointID || !belongs(point) || item.Version != 1 ||
			index.Values[position].Version != 1 ||
			index.Values[position].ModRevision != item.ModRevision {
			return BackupRuntimePage[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
		}
		expectedIndexKey, keyErr := indexKey(point)
		if keyErr != nil || expectedIndexKey != index.Values[position].Key {
			return BackupRuntimePage[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
		}
		environmentIndex, keyErr := BackupRecoveryPointEnvironmentIndexKey(point.EnvironmentID, point.ID)
		if keyErr != nil {
			return BackupRuntimePage[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
		}
		sourceIndex, keyErr := BackupRecoveryPointSourceIndexKey(point.SourceID, point.ID)
		if keyErr != nil {
			return BackupRuntimePage[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
		}
		connectorIndex, keyErr := BackupRecoveryPointConnectorIndexKey(point.ConnectorID, point.ID)
		if keyErr != nil {
			return BackupRuntimePage[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
		}
		records[position] = point
		companionKeys = append(
			companionKeys,
			environmentIndex,
			sourceIndex,
			connectorIndex,
			BackupRecoveryPointCaptureKey(point.ID),
		)
		if pruneValue := points.Values[position*2+1]; pruneValue != nil {
			prune, pruneErr := DecodeBackupRecoveryPointPruneRecord(pruneValue.Value)
			if pruneErr != nil || prune.Point != point.BackupRecoveryPointSnapshot ||
				prune.State == BackupPruneVerifiedAbsent {
				return BackupRuntimePage[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
			}
			continue
		}
		visible[position] = true
	}
	companions, err := repository.ReadRecoveryPointPageChunks(
		ctx,
		companionKeys,
		index.ReadRevision,
	)
	if err != nil {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, err
	}
	if companions == nil || companions.ReadRevision != index.ReadRevision ||
		len(companions.Values) != len(companionKeys) {
		return BackupRuntimePage[BackupRecoveryPointRecord]{}, errs.New(
			errs.KindInternal,
			"recovery point companion page is incomplete",
		)
	}
	defer etcdstore.ClearValues(companions.Values)
	page.Items = make([]etcdstore.Versioned[BackupRecoveryPointRecord], 0, len(pointIDs))
	for position, point := range records {
		primary := points.Values[position*2]
		for offset := range 3 {
			companion := companions.Values[position*4+offset]
			expectedKey := companionKeys[position*4+offset]
			if companion == nil || companion.Key != expectedKey || companion.Version != 1 ||
				companion.ModRevision != primary.ModRevision || string(companion.Value) != point.ID {
				return BackupRuntimePage[BackupRecoveryPointRecord]{}, CorruptBackupRuntimeRecord()
			}
		}
		if visible[position] {
			point.Capture, err = readRecoveryPointCapture(companions.Values[position*4+3], primary.ModRevision)
			if err != nil {
				return BackupRuntimePage[BackupRecoveryPointRecord]{}, err
			}
			page.Items = append(page.Items, etcdstore.Versioned[BackupRecoveryPointRecord]{
				Record: point, Revision: primary.ModRevision, ReadRevision: index.ReadRevision,
			})
		}
	}
	if index.More {
		page.Next = index.Values[len(index.Values)-1].Key
	}
	return page, nil
}

func (repository *Reader) ReadRecoveryPointPageChunks(
	ctx context.Context,
	keys []string,
	revision int64,
) (*etcdstore.GetManyResult, error) {
	if len(keys) == 0 || revision <= 0 {
		return nil, errs.New(errs.KindValidationFailed, "recovery point page chunk input is invalid")
	}
	combined := &etcdstore.GetManyResult{ReadRevision: revision, Values: make([]*etcdstore.KeyValue, 0, len(keys))}
	for start := 0; start < len(keys); start += etcdstore.MaximumOperations {
		end := min(start+etcdstore.MaximumOperations, len(keys))
		chunk, err := repository.store.GetMany(ctx, etcdstore.GetManyRequest{
			Keys: keys[start:end], Revision: revision,
		})
		if err != nil {
			etcdstore.ClearValues(combined.Values)
			return nil, err
		}
		if chunk == nil || chunk.ReadRevision != revision || len(chunk.Values) != end-start {
			if chunk != nil {
				etcdstore.ClearValues(chunk.Values)
			}
			etcdstore.ClearValues(combined.Values)
			return nil, errs.New(
				errs.KindInternal,
				"recovery point fixed-revision page chunk is incomplete",
			)
		}
		for position, value := range chunk.Values {
			if value != nil && value.Key != keys[start+position] {
				etcdstore.ClearValues(chunk.Values)
				etcdstore.ClearValues(combined.Values)
				return nil, errs.New(
					errs.KindInternal,
					"recovery point fixed-revision page chunk is corrupt",
				)
			}
		}
		combined.Values = append(combined.Values, chunk.Values...)
		chunk.Values = nil
	}
	return combined, nil
}
