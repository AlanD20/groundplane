package blueprints

import (
	"context"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type routeGenerations struct {
	EnvironmentID    string            `json:"environment_id"`
	RevisionID       string            `json:"revision_id"`
	RenderGeneration uint64            `json:"render_generation"`
	Routes           map[string]uint64 `json:"routes"`
	OwnedSHA256      [sha256.Size]byte `json:"owned_sha256"`
}

func RouteGenerationsKey(environmentID, revisionID string) string {
	return EnvironmentBlueprintRevisionPrefixFinal(environmentID, revisionID) + "route-generations"
}

// PrepareRouteGenerations stores the per-Route evidence alongside its owned
// identities. Predecessors can still decode and use the original epoch-1 keys.
func PrepareRouteGenerations(
	owned environmentprojection.EnvironmentOwnedIdentities,
) (keyvalue.Condition, keyvalue.Mutation, bool, error) {
	record := routeGenerations{
		EnvironmentID: owned.EnvironmentID, RevisionID: owned.RevisionID, RenderGeneration: owned.RenderGeneration,
		Routes: owned.RouteGenerations,
	}
	if len(record.Routes) == 0 {
		return keyvalue.Condition{}, keyvalue.Mutation{}, false, nil
	}
	if err := applyRouteGenerations(&owned, record); err != nil {
		return keyvalue.Condition{}, keyvalue.Mutation{}, false, err
	}
	identity, err := environmentprojection.EncodeEnvironmentOwnedIdentities(owned)
	if err != nil {
		return keyvalue.Condition{}, keyvalue.Mutation{}, false, err
	}
	record.OwnedSHA256 = sha256.Sum256(identity)
	value, err := recordcodec.Encode("blueprint-route-generations", record)
	if err != nil {
		return keyvalue.Condition{}, keyvalue.Mutation{}, false, err
	}
	key := RouteGenerationsKey(owned.EnvironmentID, owned.RevisionID)
	return keyvalue.Condition{
			Key: key,
		}, keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   key,
			Value: value,
		}, true, nil
}

func readRouteGenerations(
	ctx context.Context, store blueprintSnapshotReader,
	owned *environmentprojection.EnvironmentOwnedIdentities, identity *keyvalue.KeyValue, readRevision int64,
) error {
	if len(owned.Routes) == 0 {
		return nil
	}
	key := RouteGenerationsKey(owned.EnvironmentID, owned.RevisionID)
	result, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: readRevision})
	if err != nil {
		return err
	}
	if result == nil || result.ReadRevision != readRevision || len(result.Values) != 1 {
		return recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(result.Values)
	entry := result.Values[0]
	if entry == nil {
		return nil
	}
	if entry.Key != key || entry.ModRevision < identity.ModRevision || entry.ModRevision > readRevision ||
		identity.ModRevision <= 0 {
		return recordcodec.CorruptRecord()
	}
	value, err := recordcodec.Decode[routeGenerations](entry.Value, "blueprint-route-generations")
	if err != nil {
		return err
	}
	if value.OwnedSHA256 != sha256.Sum256(identity.Value) {
		return recordcodec.CorruptRecord()
	}
	return applyRouteGenerations(owned, value)
}

func applyRouteGenerations(owned *environmentprojection.EnvironmentOwnedIdentities, value routeGenerations) error {
	if value.EnvironmentID != owned.EnvironmentID || value.RevisionID != owned.RevisionID ||
		value.RenderGeneration != owned.RenderGeneration || len(value.Routes) != len(owned.Routes) {
		return recordcodec.CorruptRecord()
	}
	for _, identity := range owned.Routes {
		generation := value.Routes[identity.ID]
		if generation == 0 || generation > owned.RenderGeneration {
			return recordcodec.CorruptRecord()
		}
	}
	owned.RouteGenerations = value.Routes
	return nil
}
