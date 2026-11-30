package blueprints

import (
	"bytes"
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type routeGenerationReader struct {
	blueprintSnapshotReader
	got   keyvalue.GetManyRequest
	entry *keyvalue.KeyValue
}

func (reader *routeGenerationReader) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	reader.got = request
	var entry *keyvalue.KeyValue
	if reader.entry != nil {
		cloned := *reader.entry
		cloned.Value = bytes.Clone(cloned.Value)
		entry = &cloned
	}
	return &keyvalue.GetManyResult{ReadRevision: request.Revision, Values: []*keyvalue.KeyValue{entry}}, nil
}

func TestRouteGenerationSidecarKeepsLegacyIdentityAndBindsExactBytes(t *testing.T) {
	owned := environmentprojection.EnvironmentOwnedIdentities{
		EnvironmentID: ids.New(ids.KindEnvironment), RevisionID: ids.New(ids.KindTask), RenderGeneration: 6,
	}
	owned.Routes = []environmentprojection.OwnedIdentity{{
		Name: "api.example.test\x00/", ID: ids.New(ids.KindRoute), BirthRevisionID: owned.RevisionID,
	}}
	oldBytes, err := environmentprojection.EncodeEnvironmentOwnedIdentities(owned)
	if err != nil {
		t.Fatal(err)
	}
	routeID := owned.Routes[0].ID
	owned.RouteGenerations = map[string]uint64{routeID: 2}
	newBytes, err := environmentprojection.EncodeEnvironmentOwnedIdentities(owned)
	if err != nil || !bytes.Equal(newBytes, oldBytes) {
		t.Fatalf("legacy owned identity changed: %v", err)
	}
	condition, side, found, err := PrepareRouteGenerations(owned)
	if err != nil || !found || side.Key != condition.Key || condition.ModRevision != 0 {
		t.Fatalf("sidecar was not prepared as an immutable write: condition=%+v found=%t err=%v", condition, found, err)
	}
	legacy, err := environmentprojection.DecodeEnvironmentOwnedIdentities(oldBytes)
	if err != nil {
		t.Fatal(err)
	}
	reader := &routeGenerationReader{entry: &keyvalue.KeyValue{Key: side.Key, Value: side.Value, ModRevision: 7}}
	identity := &keyvalue.KeyValue{Value: oldBytes, ModRevision: 7}
	err = readRouteGenerations(t.Context(), reader, &legacy, identity, 10)
	if err != nil || reader.got.Revision != 10 || legacy.RouteGenerations[routeID] != 2 {
		t.Fatalf("pinned generation was not recovered: %+v err=%v", legacy.RouteGenerations, err)
	}

	other := environmentprojection.CloneEnvironmentOwnedIdentities(legacy)
	other.Routes[0].BirthRevisionID = ids.New(ids.KindTask)
	changedBytes, err := environmentprojection.EncodeEnvironmentOwnedIdentities(other)
	if err != nil {
		t.Fatal(err)
	}
	identity.Value = changedBytes
	if err := readRouteGenerations(t.Context(), reader, &other, identity, 10); err == nil {
		t.Fatal("accepted generation evidence for different owned identity bytes")
	}
}
