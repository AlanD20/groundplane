package backingpostgresruntime

import (
	"context"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const settingsKind = "backing-postgres-runtime-settings"

type Settings struct {
	ID      string                                       `json:"id"`
	Changes *backingchange.PostgresRuntimeChangeSettings `json:"changes,omitempty"`
}

func SettingsKey(environmentID, serviceID string) string {
	return "/v1/records/backing-postgres-settings/" + environmentID + "/" + serviceID
}

func ReadSettings(ctx context.Context, store interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}, environmentID, serviceID string, revision int64) (Settings, keyvalue.Condition, error) {
	guard := keyvalue.Condition{Key: SettingsKey(environmentID, serviceID)}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Revision: revision, Keys: []string{guard.Key}})
	if err != nil {
		return Settings{}, guard, err
	}
	if read == nil || revision <= 0 || read.ReadRevision != revision || len(read.Values) != 1 {
		return Settings{}, guard, errs.New(errs.KindInternal, "missing PostgreSQL settings snapshot")
	}
	defer keyvalue.ClearValues(read.Values)
	if row := read.Values[0]; row != nil {
		if row.Key != guard.Key || row.ModRevision <= 0 || row.ModRevision > revision {
			return Settings{}, guard, errs.New(errs.KindInternal, "invalid PostgreSQL settings snapshot")
		}
		guard.ModRevision = row.ModRevision
		saved, err := recordcodec.Decode[Settings](row.Value, settingsKind)
		return saved, guard, err
	}
	return Settings{}, guard, nil
}

func (s Settings) Mutation(guard keyvalue.Condition) (keyvalue.Mutation, error) {
	value, err := recordcodec.Encode(settingsKind, s)
	return keyvalue.Mutation{Type: keyvalue.MutationPut, Key: guard.Key, Value: value}, err
}
