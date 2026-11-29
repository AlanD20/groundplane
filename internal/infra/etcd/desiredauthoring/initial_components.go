package desiredauthoring

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/components"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// The first direct metadata publication must capture the provisioned slots,
// since no earlier desired projection exists to supply their identities.
func initialComponents(ctx context.Context, store Store, environmentID string, revision int64) (
	[]components.Record, map[string]core.ComponentSpec, []keyvalue.Condition, error,
) {
	var records []components.Record
	specs := make(map[string]core.ComponentSpec, 2)
	var conditions []keyvalue.Condition
	for _, capability := range []core.ComponentCapability{core.ComponentCapabilityHTTPRouter, core.ComponentCapabilityEdgeTunnel} {
		slot := components.EnvironmentCapabilityKey(environmentID, capability)
		index, err := initialComponentValue(ctx, store, slot, revision)
		if err != nil {
			return nil, nil, nil, err
		}
		condition := keyvalue.Condition{Key: slot}
		if index != nil {
			condition.ModRevision = index.ModRevision
		}
		conditions = append(conditions, condition)
		if index == nil {
			continue
		}
		id := string(index.Value)
		clear(index.Value)
		if ids.Validate(ids.KindComponent, id) != nil {
			return nil, nil, nil, invalidInitialComponent()
		}
		key := components.RecordKey(id)
		value, err := initialComponentValue(ctx, store, key, revision)
		if err != nil {
			return nil, nil, nil, err
		}
		if value == nil {
			return nil, nil, nil, invalidInitialComponent()
		}
		record, err := components.DecodeRecord(value.Value)
		clear(value.Value)
		desired := record.Desired
		selected, _ := desired.Kind.EnvironmentCapability()
		if err != nil || desired.ID != id || desired.Owner != core.ComponentOwnerEnvironment ||
			desired.OwnerID != environmentID || selected != capability || desired.Enabled ||
			desired.Config.Caddy != nil || desired.Config.Envoy != nil || desired.Config.CloudflareTunnel != nil ||
			len(record.Runtime.GeneratedServices) != 0 || record.Runtime.PinnedIPv4 != "" || record.Runtime.Healthy {
			return nil, nil, nil, invalidInitialComponent()
		}
		records = append(records, record)
		specs[string(capability)] = core.ComponentSpec{Implementation: desired.Kind}
		conditions = append(conditions, keyvalue.Condition{Key: key, ModRevision: value.ModRevision})
	}
	return records, specs, conditions, nil
}

func initialComponentValue(ctx context.Context, store Store, key string, revision int64) (*keyvalue.KeyValue, error) {
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return nil, invalidInitialComponent()
	}
	value := read.Values[0]
	if value != nil && (value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision) {
		clear(value.Value)
		return nil, invalidInitialComponent()
	}
	return value, nil
}

func invalidInitialComponent() error {
	return errs.New(errs.KindStateConflict, "Environment initial Component selection changed")
}
