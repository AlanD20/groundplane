package networkreservations

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func (planner *Planner) readPreviewPools(
	ctx context.Context,
	revision int64,
) (keyvalue.Versioned[previewPoolRegistry], error) {
	read, err := planner.readPoolValues(ctx, revision, previewPoolRegistryKey)
	if err != nil {
		return keyvalue.Versioned[previewPoolRegistry]{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	return decodePreviewPools(read.Values[0], read.ReadRevision)
}

func (planner *Planner) readAllocationPools(ctx context.Context, revision int64) (
	keyvalue.Versioned[EnvironmentPoolRegistry], keyvalue.Versioned[previewPoolRegistry], error,
) {
	read, err := planner.readPoolValues(ctx, revision, EnvironmentPoolRegistryKey, previewPoolRegistryKey)
	if err != nil {
		return keyvalue.Versioned[EnvironmentPoolRegistry]{}, keyvalue.Versioned[previewPoolRegistry]{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	environments, err := decodeEnvironmentPools(read.Values[0], read.ReadRevision)
	if err != nil {
		return keyvalue.Versioned[EnvironmentPoolRegistry]{}, keyvalue.Versioned[previewPoolRegistry]{}, err
	}
	previews, err := decodePreviewPools(read.Values[1], read.ReadRevision)
	return environments, previews, err
}

func (planner *Planner) readPoolValues(
	ctx context.Context,
	revision int64,
	keys ...string,
) (*keyvalue.GetManyResult, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return nil, err
	}
	read, err := planner.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, corruptPreviewPools()
	}
	if len(read.Values) != len(keys) || read.ReadRevision <= 0 || revision != 0 && read.ReadRevision != revision {
		keyvalue.ClearValues(read.Values)
		return nil, corruptPreviewPools()
	}
	for index, value := range read.Values {
		if value != nil &&
			(value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision) {
			keyvalue.ClearValues(read.Values)
			return nil, corruptPreviewPools()
		}
	}
	return read, nil
}

func decodeEnvironmentPools(
	value *keyvalue.KeyValue,
	readRevision int64,
) (keyvalue.Versioned[EnvironmentPoolRegistry], error) {
	pools := EnvironmentPoolRegistry{Reservations: make(map[string]string)}
	if value != nil {
		decoded, err := recordcodec.Decode[EnvironmentPoolRegistry](value.Value, "environment_pool_registry")
		if err != nil || ValidateEnvironmentPoolRegistry(decoded) != nil {
			return keyvalue.Versioned[EnvironmentPoolRegistry]{}, CorruptEnvironmentPoolRegistry()
		}
		pools = decoded
	}
	return keyvalue.Versioned[EnvironmentPoolRegistry]{
		Record: pools, Revision: keyvalue.RevisionOf(value), ReadRevision: readRevision,
	}, nil
}

func decodePreviewPools(value *keyvalue.KeyValue, readRevision int64) (keyvalue.Versioned[previewPoolRegistry], error) {
	var pools previewPoolRegistry
	if value != nil {
		decoded, err := recordcodec.Decode[previewPoolRegistry](value.Value, previewPoolRegistryKind)
		if err != nil || decoded.validate() != nil {
			return keyvalue.Versioned[previewPoolRegistry]{}, corruptPreviewPools()
		}
		pools = decoded
	}
	if pools.Pools == nil {
		pools.Pools = make(map[string]PreviewPoolReservation)
	}
	if pools.Leases == nil {
		pools.Leases = make(map[string]PreviewEnvironmentLease)
	}
	return keyvalue.Versioned[previewPoolRegistry]{
		Record: pools, Revision: keyvalue.RevisionOf(value), ReadRevision: readRevision,
	}, nil
}
