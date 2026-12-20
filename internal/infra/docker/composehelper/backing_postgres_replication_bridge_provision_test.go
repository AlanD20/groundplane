package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresNativeReplicationBridgeProvisionRequiresSeparateExactGrants(t *testing.T) {
	ctx := t.Context()
	standby := postgresStandbyCreateFixture(t)
	spec := (PostgresReplicationPrivateBridge{Standby: standby, Subnet: netip.MustParsePrefix("10.68.33.0/24"), Gateway: netip.MustParseAddr("10.68.33.1")}).spec()
	docker, state := postgresPrivateBridgeProvisionFixture(t, spec, standby.NetworkID, standby.SourceEndpointID)
	before, err := PreparePostgresReplicationPrivateBridgeCreate(ctx, docker, spec)
	if err != nil {
		t.Fatal(err)
	}
	grant := testPostgresPrivateBridgeGrant(before, 42)
	create, err := PlanPostgresReplicationPrivateBridgeCreate(ctx, docker, spec, grant)
	if err != nil || len(create.Args) < 3 || !slices.Equal(create.Args[:2], []string{"network", "create"}) ||
		!slices.Contains(create.Args, "--internal") || !slices.Contains(create.Args, "--scope=local") ||
		!slices.Contains(
			create.Args,
			"--subnet="+spec.Subnet.String(),
		) || !slices.Contains(create.Args, "--gateway="+spec.Gateway.String()) ||
		!slices.Contains(create.Args, "--label="+postgresPrivateBridgePlanLabel+"="+spec.Scope.Attempt.Input.SHA256) {
		t.Fatalf("valid preparation did not produce the closed bridge create: %+v %v", create, err)
	}
	for _, mutate := range []func(*PostgresReplicationPrivateBridgeGrant){
		func(bad *PostgresReplicationPrivateBridgeGrant) { bad.Replay = true },
		func(bad *PostgresReplicationPrivateBridgeGrant) {
			bad.Preflight.Action = PostgresReplicationBridgeAttach
		},
		func(bad *PostgresReplicationPrivateBridgeGrant) { bad.Preflight.Scope.SHA256 = strings.Repeat("d", 64) },
		func(bad *PostgresReplicationPrivateBridgeGrant) {
			bad.Preflight.ObservedAt = before.ObservedAt.Add(-time.Second)
			bad.AdmittedAt = before.ObservedAt.Add(-time.Second)
			bad.ExpiresAt = before.ObservedAt.Add(-time.Millisecond)
		},
	} {
		bad := grant
		mutate(&bad)
		if action, err := PlanPostgresReplicationPrivateBridgeCreate(ctx, docker, spec, bad); err == nil ||
			len(action.Args) != 0 {
			t.Fatalf("invalid create grant yielded a mutation: %+v %v", action, err)
		}
	}
	state.createdAt = time.Now().UTC()
	if action, err := PlanPostgresReplicationPrivateBridgeCreate(ctx, docker, spec, grant); err == nil ||
		len(action.Args) != 0 {
		t.Fatalf("existing name yielded a second create: %+v %v", action, err)
	}
	if _, err := ObserveCreatedPostgresReplicationPrivateBridge(ctx, docker, spec, grant, strings.Repeat("e", 64)); err == nil {
		t.Fatal("created bridge readback accepted a different Docker ID")
	}
	created, err := ObserveCreatedPostgresReplicationPrivateBridge(ctx, docker, spec, grant, standby.NetworkID)
	if err != nil || created.NetworkID != standby.NetworkID {
		t.Fatalf("exact returned bridge ID could not be reconciled: %+v %v", created, err)
	}
	attachBefore, err := PreparePostgresReplicationPrivateBridgeAttach(ctx, docker, spec, created)
	if err != nil {
		t.Fatal(err)
	}
	attachGrant := testPostgresPrivateBridgeGrant(attachBefore, 44)
	attach, err := PlanPostgresReplicationPrivateBridgeAttach(ctx, docker, spec, created, attachGrant)
	if err != nil ||
		!slices.Equal(
			attach.Args,
			[]string{"network", "connect", "--gw-priority=-1", "--ip=" + spec.SourceAddress.String(),
				created.NetworkID, spec.Scope.Source.Target.ContainerID},
		) {
		t.Fatalf("attach command has unexpected authority: %+v %v", attach, err)
	}
	state.dormant = true
	if _, err := PlanPostgresReplicationPrivateBridgeAttach(ctx, docker, spec, created, attachGrant); err == nil {
		t.Fatal("unexpected dormant consumer did not block attachment")
	}
	state.dormant = false
	state.changedServing = true
	if _, err := PlanPostgresReplicationPrivateBridgeAttach(ctx, docker, spec, created, attachGrant); err == nil {
		t.Fatal("serving gateway drift did not invalidate grant")
	}
	state.changedServing = false
	state.attached = true
	if _, err := PlanPostgresReplicationPrivateBridgeAttach(ctx, docker, spec, created, attachGrant); err == nil {
		t.Fatal("already-attached source yielded another connect")
	}
	attachGrant.Replay = true
	if _, err := PlanPostgresReplicationPrivateBridgeAttach(ctx, docker, spec, created, attachGrant); err == nil {
		t.Fatal("attachment replay yielded a mutation")
	}
	proof, err := ObserveAttachedPostgresReplicationPrivateBridge(ctx, docker, spec, created, attachGrant)
	if err != nil || proof.SourceEndpointID != standby.SourceEndpointID ||
		proof.AttachRevision != attachGrant.Revision {
		t.Fatalf("read-only attachment replay lost exact endpoint: %+v %v", proof, err)
	}
	state.changedServing = true
	if _, err := ObserveAttachedPostgresReplicationPrivateBridge(ctx, docker, spec, created, attachGrant); err == nil {
		t.Fatal("changed serving network was accepted after attachment")
	}
}

func testPostgresPrivateBridgeGrant(
	preflight PostgresReplicationPrivateBridgePreflight,
	revision int64,
) PostgresReplicationPrivateBridgeGrant {
	return PostgresReplicationPrivateBridgeGrant{Preflight: preflight, Revision: revision,
		AdmittedAt: preflight.ObservedAt, ExpiresAt: preflight.ObservedAt.Add(10 * time.Second)}
}

func TestPostgresNativeReplicationBridgeRecoveryRequiresExactSavedCreation(t *testing.T) {
	ctx := t.Context()
	standby := postgresStandbyCreateFixture(t)
	spec := (PostgresReplicationPrivateBridge{Standby: standby, Subnet: netip.MustParsePrefix("10.68.33.0/24"), Gateway: netip.MustParseAddr("10.68.33.1")}).spec()
	docker, state := postgresPrivateBridgeProvisionFixture(t, spec, standby.NetworkID, standby.SourceEndpointID)
	before, err := PreparePostgresReplicationPrivateBridgeCreate(ctx, docker, spec)
	if err != nil {
		t.Fatal(err)
	}
	before.ObservedAt = spec.Scope.Attempt.StartedAt.Add(time.Second)
	grant := testPostgresPrivateBridgeGrant(before, 42)
	spec.Scope.Attempt.Deadline = grant.ExpiresAt.Add(time.Second)
	state.createdAt = grant.AdmittedAt.Add(time.Second)
	if _, err := RecoverCreatedPostgresReplicationPrivateBridge(ctx, docker, spec, grant, standby.NetworkID); err == nil {
		t.Fatal("fresh grant accepted on the readback-only path")
	}
	grant.Replay = true
	if _, err := ObserveCreatedPostgresReplicationPrivateBridge(ctx, docker, spec, grant, standby.NetworkID); err == nil {
		t.Fatal("forward observer bypassed the original deadline")
	}
	got, err := RecoverCreatedPostgresReplicationPrivateBridge(ctx, docker, spec, grant, standby.NetworkID)
	if err != nil || got.NetworkID != standby.NetworkID || !got.CreatedAt.Equal(state.createdAt) ||
		!got.ObservedAt.After(spec.Scope.Attempt.Deadline) {
		t.Fatalf("replacement did not reobserve the original creation after its deadline: %+v %v", got, err)
	}
	state.createdAt = grant.ExpiresAt.Add(time.Second)
	if _, err := RecoverCreatedPostgresReplicationPrivateBridge(ctx, docker, spec, grant, standby.NetworkID); err == nil {
		t.Fatal("replacement accepted a bridge created after the grant expired")
	}
}

type postgresPrivateBridgeProvisionState struct {
	createdAt                         time.Time
	attached, changedServing, dormant bool
}

func postgresPrivateBridgeProvisionFixture(t *testing.T, spec PostgresReplicationPrivateBridgeSpec, id, endpoint string,
) (runner.Runner, *postgresPrivateBridgeProvisionState) {
	t.Helper()
	name, err := networkname.New(spec.Network)
	if err != nil {
		t.Fatal(err)
	}
	state := &postgresPrivateBridgeProvisionState{}
	source := spec.Scope.Source
	foreign := strings.Repeat("f", 64)
	type fields = map[string]any
	marshal := func(value fields) []byte {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	docker := runner.NewFake()
	docker.RunFunc = func(_ context.Context, command runner.RunCmdOpts) (runner.Result, error) {
		switch {
		case slices.Equal(command.Args[:2], []string{"network", "ls"}):
			if state.createdAt.IsZero() {
				return runner.Result{}, nil
			}
			return runner.Result{Stdout: []byte(id + " " + name + "\n")}, nil
		case slices.Equal(command.Args[:2], []string{"network", "inspect"}):
			if command.Args[len(command.Args)-1] != id {
				t.Fatal("inspection was widened from exact created ID")
			}
			endpoints := fields{}
			if state.attached {
				endpoints[source.Target.ContainerID] = fields{
					"Name":        "test-source",
					"EndpointID":  endpoint,
					"IPv4Address": "10.68.33.2/24",
				}
			}
			data := fields{
				"Id":         id,
				"Name":       name,
				"Created":    state.createdAt,
				"Driver":     "bridge",
				"Scope":      "local",
				"Internal":   true,
				"Options":    fields{postgresPrivateBridgeGatewayMode: "isolated"},
				"Labels":     postgresPrivateBridgeLabels(spec),
				"Containers": endpoints,
				"IPAM": fields{
					"Driver": "default",
					"Config": []fields{{"Subnet": spec.Subnet.String(), "Gateway": spec.Gateway.String()}},
				},
			}
			return runner.Result{Stdout: marshal(data)}, nil
		case slices.Equal(command.Args[:2], []string{"container", "ls"}):
			return runner.Result{Stdout: []byte(foreign + "\n" + source.Target.ContainerID + "\n")}, nil
		case slices.Equal(command.Args[:2], []string{"container", "inspect"}):
			gateway := "10.43.0.1"
			if state.changedServing {
				gateway = "10.43.0.8"
			}
			networks := fields{
				"serving": fields{"NetworkID": strings.Repeat("3", 64), "EndpointID": strings.Repeat("4", 64),
					"IPAddress": "10.43.0.2", "IPPrefixLen": 24, "Gateway": gateway},
			}
			if state.attached {
				networks[name] = fields{
					"NetworkID":   id,
					"EndpointID":  endpoint,
					"IPAddress":   spec.SourceAddress.String(),
					"IPPrefixLen": 24,
					"GwPriority":  -1,
					"IPAMConfig":  fields{"IPv4Address": spec.SourceAddress.String()},
				}
			}
			primary := fields{
				"ID":         source.Target.ContainerID,
				"Name":       "/test-source",
				"Image":      source.Target.ImageID,
				"Mode":       "serving",
				"ConfigHash": source.ConfigHash,
				"Running":    true,
				"StartedAt":  source.Target.StartedAt,
				"Networks":   networks,
			}
			if len(command.Args) == 5 {
				return runner.Result{Stdout: marshal(primary)}, nil
			}
			unrelated := fields{"ID": foreign, "Name": "/unrelated", "Mode": "unrelated"}
			if state.dormant {
				unrelated["Networks"] = fields{name: fields{"NetworkID": id}}
			}
			return runner.Result{Stdout: append(append(marshal(primary), '\n'), marshal(unrelated)...)}, nil
		default:
			t.Fatalf("private bridge inspection attempted mutation: %v", command.Args)
		}
		return runner.Result{}, nil
	}
	return docker, state
}
