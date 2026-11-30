package transport

import (
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestRemoteAgentWorkWithoutIngressOwners(t *testing.T) {
	resolver := &RemoteWorkResolver{operations: []workexecution.Operation{
		workexecution.Environment, workexecution.Release, workexecution.PrivateOrigin, workexecution.PublicIngress,
	}}
	ordinary := []workexecution.Operation{workexecution.Environment, workexecution.Release}
	available, err := resolver.availableOperations(ordinary)
	if err != nil || !slices.Equal(available, ordinary) {
		t.Fatalf("remote Agent cannot register ordinary Work: %v, %v", available, err)
	}
	if _, err := resolver.availableOperations(ordinary[:1]); err == nil {
		t.Fatal("missing required Release owner was silently accepted")
	}
	installed := append(slices.Clone(ordinary), workexecution.PublicIngress)
	available, err = resolver.availableOperations(installed)
	if err != nil || !slices.Equal(available, installed) {
		t.Fatalf("remote Agent lost an installed public ingress owner: %v, %v", available, err)
	}
}
