package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestManagedPostgresAdoptionRequiresUniqueLiveAliasAndExactBridge(t *testing.T) {
	for _, trial := range []struct {
		name string
		edit func(*postgresAdoptionBridge, []postgresAdoptionBridgeMember)
	}{
		{name: "one established primary alias and another active consumer"},
		{name: "contested stable alias", edit: func(network *postgresAdoptionBridge, members []postgresAdoptionBridgeMember) {
			original := members[0].Networks[network.Name]
			consumer := members[1].Networks[network.Name]
			consumer.DNSNames = []string{strings.ToUpper(original.Aliases[0]) + "."}
			members[1].Networks[network.Name] = consumer
		}},
		{name: "primary loses stable alias", edit: func(network *postgresAdoptionBridge, members []postgresAdoptionBridgeMember) {
			original := members[0].Networks[network.Name]
			original.Aliases = nil
			members[0].Networks[network.Name] = original
		}},
		{name: "primary attaches to another endpoint", edit: func(network *postgresAdoptionBridge, members []postgresAdoptionBridgeMember) {
			original := members[0].Networks[network.Name]
			original.EndpointID = strings.Repeat("f", 64)
			members[0].Networks[network.Name] = original
		}},
		{name: "primary publishes a host port", edit: func(_ *postgresAdoptionBridge, members []postgresAdoptionBridgeMember) {
			members[0].PortBindings = map[string]json.RawMessage{"5432/tcp": json.RawMessage("[]")}
		}},
		{name: "foreign owned bridge", edit: func(network *postgresAdoptionBridge, _ []postgresAdoptionBridgeMember) {
			network.Labels["com.groundplane.environment-id"] = ids.New(ids.KindEnvironment)
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			bridge, prior, subnet, members := postgresAdoptionBridgeFixture(t)
			if trial.edit != nil {
				trial.edit(&bridge, members)
			}
			if !validPostgresAdoptionBridge(bridge, prior, "consumer", subnet) {
				if trial.edit == nil {
					t.Fatal("the exact owned bridge was rejected")
				}
				return
			}
			endpoint, err := matchPostgresAdoptionEndpoint(bridge, prior, subnet, members)
			if trial.edit == nil {
				if err != nil || endpoint.DockerID != bridge.ID ||
					endpoint.EndpointID != members[0].Networks[bridge.Name].EndpointID ||
					endpoint.IP.String() != "172.30.0.2" {
					t.Fatalf("the stable alias could not resolve to the exact primary: %+v, %v", endpoint, err)
				}
			} else if err == nil {
				t.Fatal("drifted network or ambiguous alias was accepted")
			}
		})
	}
}

func TestManagedPostgresAdoptionBracketsLivePrimaryAndRetainedInode(t *testing.T) {
	_, catalog := postgresRecoveryCatalogFixture()
	primary := catalog.Primary
	bridge, prior, subnet, members := postgresAdoptionBridgeFixture(t)
	prior.Target.StartedAt = primary.PostmasterStartedAt.Add(-time.Second)
	input := ManagedPostgresAdoptionPreflightInput{ConsumerSubnet: subnet}
	endpoint, err := matchPostgresAdoptionEndpoint(bridge, prior, subnet, members)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := postgresAdoptionSnapshot{Storage: PostgresDataIdentity{Device: 3, Inode: 11}, Endpoint: endpoint}
	for _, mode := range []string{"unchanged", "inode", "endpoint", "postmaster", "read-only"} {
		t.Run(mode, func(t *testing.T) {
			inspections, probes := 0, 0
			proof, err := verifyManagedPostgresAdoptionPreflight(t.Context(), input, prior,
				func(context.Context) (postgresAdoptionSnapshot, error) {
					inspections++
					observed := snapshot
					if inspections == 2 && mode == "inode" {
						observed.Storage.Inode++
					} else if inspections == 2 && mode == "endpoint" {
						observed.Endpoint.EndpointID = strings.Repeat("e", 64)
					}
					return observed, nil
				}, func(_ context.Context, address netip.Addr) (postgres16protocol.RecoveryCatalogPrimary, error) {
					if address != endpoint.IP {
						t.Fatal("SQL ran against another endpoint")
					}
					probes++
					observed := primary
					if probes == 2 && mode == "postmaster" {
						observed.PostmasterStartedAt = observed.PostmasterStartedAt.Add(time.Millisecond)
					} else if mode == "read-only" {
						return postgres16protocol.RecoveryCatalogPrimary{}, invalidManagedPostgresAdoptionPreflight()
					}
					return observed, nil
				}, func() time.Time { return primary.PostmasterStartedAt.Add(time.Second) })
			if mode == "unchanged" {
				if err != nil || inspections != 2 || probes != 2 || proof.Storage.Inode != snapshot.Storage.Inode ||
					proof.ConsumerEndpointID != endpoint.EndpointID || proof.Primary != primary {
					t.Fatalf("the exact running primary was not proved: %+v, %v", proof, err)
				}
			} else if err == nil || proof.ContainerID != "" {
				t.Fatal("drifted preflight produced adoption evidence")
			}
		})
	}
}

func postgresAdoptionBridgeFixture(t *testing.T) (postgresAdoptionBridge, backingchange.DirectPredecessor, netip.Prefix,
	[]postgresAdoptionBridgeMember,
) {
	t.Helper()
	subnet := netip.MustParsePrefix("172.30.0.0/24")
	prior := backingchange.DirectPredecessor{
		ConsumerNetworkID: ids.New(ids.KindNetwork),
		Target: backingchange.FenceTarget{
			ContainerID: strings.Repeat(
				"c",
				64,
			), ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
		},
	}
	raw := `{"Id":"` + strings.Repeat("b", 64) + `","Name":"consumer","Scope":"local","Driver":"bridge",` +
		`"IPAM":{"Driver":"default","Config":[{"Subnet":"172.30.0.0/24","Gateway":"172.30.0.1"}]}}`
	var bridge postgresAdoptionBridge
	if err := json.Unmarshal([]byte(raw), &bridge); err != nil {
		t.Fatal(err)
	}
	bridge.Labels = map[string]string{"com.groundplane.managed": "true", "com.groundplane.kind": "network",
		"com.groundplane.project-id": prior.Target.ProjectID, "com.groundplane.environment-id": prior.Target.EnvironmentID,
		"com.docker.compose.project": "gp-" + strings.ToLower(prior.Target.EnvironmentID)}
	peerID := strings.Repeat("d", 64)
	bridge.Containers = map[string]postgresAdoptionBridgeEndpoint{
		prior.Target.ContainerID: {Name: "database", EndpointID: strings.Repeat("1", 64), IPv4Address: "172.30.0.2/24"},
		peerID:                   {Name: "app", EndpointID: strings.Repeat("2", 64), IPv4Address: "172.30.0.3/24"},
	}
	primaryEndpoint := postgresPrivateBridgeSourceEndpoint{NetworkID: bridge.ID, EndpointID: strings.Repeat("1", 64),
		IPAddress: "172.30.0.2", IPPrefixLen: 24, Aliases: []string{backingendpoint.New(prior.Target.ServiceID)}}
	peer := postgresPrivateBridgeSourceEndpoint{NetworkID: bridge.ID, EndpointID: strings.Repeat("2", 64),
		IPAddress: "172.30.0.3", IPPrefixLen: 24, Aliases: []string{"app"}}
	members := []postgresAdoptionBridgeMember{
		{ID: prior.Target.ContainerID, Name: "/database", Mode: bridge.Name, Running: true,
			Networks: map[string]postgresPrivateBridgeSourceEndpoint{bridge.Name: primaryEndpoint}},
		{
			ID:       peerID,
			Name:     "/app",
			Running:  true,
			Networks: map[string]postgresPrivateBridgeSourceEndpoint{bridge.Name: peer},
		},
	}
	return bridge, prior, subnet, members
}
