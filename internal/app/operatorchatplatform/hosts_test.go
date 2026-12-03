package operatorchatplatform

import (
	"bytes"
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestControllerChatHostSurvivesFirstAgentEnrollment(t *testing.T) {
	t.Parallel()

	store := &chatHostStore{records: make(map[string]keyvalue.KeyValue)}
	readController := func() operatorchat.Host {
		t.Helper()
		hosts, err := operatorChatHosts(t.Context(), store)
		if err != nil || len(hosts) != 1 {
			t.Fatalf("read chat hosts = %#v, %v", hosts, err)
		}
		if hosts[0].ID != operatorchat.LocalControllerID || hosts[0].Kind != operatorchat.Control {
			t.Fatalf("invalid Controller target: %#v", hosts[0])
		}
		return hosts[0]
	}

	if host := readController(); host.IsAgentHost() || host.PlacementID != "" {
		t.Fatalf("fresh Controller has an Agent: %#v", host)
	}
	agentID := ids.New(ids.KindAgent)
	enrollment, err := hostbindings.PrepareLocalEnrollment(t.Context(), store, agentID)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range enrollment.Mutations {
		store.records[mutation.Key] = keyvalue.KeyValue{
			Key:         mutation.Key,
			Value:       mutation.Value,
			ModRevision: 2,
		}
	}
	host := readController()
	if !host.ColocatedAgent || !host.IsAgentHost() ||
		!host.MatchesAgentPlacement(host.PlacementID, agentID) ||
		host.MatchesAgentPlacement(host.PlacementID, ids.New(ids.KindAgent)) {
		t.Fatalf("incorrect local Agent projection: %#v", host)
	}
	delete(store.records, hostbindings.HostKey(host.PlacementID))
	if host := readController(); host.IsAgentHost() {
		t.Fatalf("removed local Agent is still selectable: %#v", host)
	}
}

type chatHostStore struct {
	keyvalue.Store
	records map[string]keyvalue.KeyValue
}

func (store *chatHostStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	read := &keyvalue.GetManyResult{
		Values: make([]*keyvalue.KeyValue, len(request.Keys)), ReadRevision: 3, ResponseRevision: 3,
	}
	for index, key := range request.Keys {
		if value, ok := store.records[key]; ok {
			value.Value = bytes.Clone(value.Value)
			read.Values[index] = &value
		}
	}
	return read, nil
}

func (*chatHostStore) Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error) {
	return &keyvalue.RangeResult{ReadRevision: 3, ResponseRevision: 3}, nil
}
