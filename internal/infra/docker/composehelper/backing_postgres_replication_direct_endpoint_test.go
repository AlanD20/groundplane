package composehelper

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestDirectReplicationAliasRequiresExclusiveConsumerNetworkOwnership(t *testing.T) {
	const alias = "gp-svc-backup-target"
	serving := executionplan.PostgresReplicationServingStarted{
		Network: "consumer-net", NetworkID: "network", EndpointID: "candidate-endpoint",
		Address: netip.MustParseAddr("172.22.0.5"),
	}
	members := map[string]directReplicationMember{
		"candidate": {EndpointID: serving.EndpointID},
		"consumer":  {EndpointID: "consumer-endpoint"},
	}
	const candidate = `{"ID":"candidate","Name":"/candidate","Networks":{"consumer-net":{"NetworkID":"network","EndpointID":"candidate-endpoint","IPAddress":"172.22.0.5","Aliases":["gp-svc-backup-target"]}}}`
	for _, test := range []struct {
		name, consumerName, names, endpoint string
		wantErr                             bool
	}{
		{name: "unrelated consumer", consumerName: "consumer", names: "app", endpoint: "consumer-endpoint"},
		{name: "DNS name collision", consumerName: "consumer", names: "GP-SVC-BACKUP-TARGET.", endpoint: "consumer-endpoint", wantErr: true},
		{name: "container name collision", consumerName: alias, names: "app", endpoint: "consumer-endpoint", wantErr: true},
		{name: "attachment changed", consumerName: "consumer", names: "app", endpoint: "new-endpoint", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			const peer = `{"ID":"consumer","Name":"/%s","Networks":{"consumer-net":{"NetworkID":"network","EndpointID":"%s","DNSNames":["%s"]}}}`
			raw := candidate + "\n" + fmt.Sprintf(peer, test.consumerName, test.endpoint, test.names)
			err := verifyDirectReplicationAliasBatch(
				[]byte(raw),
				[]string{"candidate", "consumer"},
				members,
				alias,
				serving,
				"candidate",
			)
			if (err != nil) != test.wantErr {
				t.Fatalf("exclusive Direct alias proof returned %v, want error %v", err, test.wantErr)
			}
		})
	}
}

func TestDirectReplicationAliasCensusRejectsReturningOriginal(t *testing.T) {
	const alias = "gp-svc-backup-target"
	candidate, original := strings.Repeat("a", 64), strings.Repeat("b", 64)
	serving := executionplan.PostgresReplicationServingStarted{
		Network: "consumer-net", NetworkID: strings.Repeat("c", 64), EndpointID: strings.Repeat("d", 64),
		Address: netip.MustParseAddr("172.22.0.5"),
	}
	for _, reattached := range []bool{false, true} {
		fake := runner.NewFake()
		reads := 0
		fake.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
			reads++
			switch reads {
			case 1, 3:
				if len(call.Args) != 5 || call.Args[0] != "network" || call.Args[1] != "inspect" ||
					call.Args[4] != serving.NetworkID {
					t.Fatalf("unexpected network census: %v", call.Args)
				}
				members := fmt.Sprintf(`"%s":{"EndpointID":"%s"}`, candidate, serving.EndpointID)
				if reads == 3 && reattached {
					members += fmt.Sprintf(`,"%s":{"EndpointID":"%s"}`, original, strings.Repeat("e", 64))
				}
				return runner.Result{Stdout: []byte("{" + members + "}")}, nil
			case 2:
				if len(call.Args) != 5 || call.Args[0] != "container" || call.Args[1] != "inspect" ||
					call.Args[4] != candidate {
					t.Fatalf("unexpected member readback: %v", call.Args)
				}
				const format = `{"ID":"%s","Name":"/candidate","Networks":{"%s":{
					"NetworkID":"%s","EndpointID":"%s","IPAddress":"%s","Aliases":["%s"]}}}`
				observed := fmt.Sprintf(
					format,
					candidate,
					serving.Network,
					serving.NetworkID,
					serving.EndpointID,
					serving.Address,
					alias,
				)
				return runner.Result{Stdout: []byte(strings.ReplaceAll(observed, "\n", ""))}, nil
			default:
				t.Fatalf("unexpected Docker effect: %v", call.Args)
				return runner.Result{}, nil
			}
		}
		err := verifyDirectReplicationAlias(t.Context(), fake, alias, serving, candidate, original)
		if reads != 3 || (err != nil) != reattached {
			t.Fatalf("census reads = %d, original reattached %t, error %v", reads, reattached, err)
		}
	}
}
