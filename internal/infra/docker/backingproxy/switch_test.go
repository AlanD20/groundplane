package backingproxy

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// QA BAK-23/24. An activation whose response was lost must converge through
// live and restart observation on the same proxy, without a second write.
func TestSwitchConfirmsExactLiveAndRestartGenerationAfterLostReply(t *testing.T) {
	executor, daemon, selected, transition := fixture(t)
	daemon.activationError = errors.New("reply lost")
	actual, err := executor.Switch(t.Context(), selected, transition, daemon.record)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := transition.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.AfterDigest()
	if actual.ContainerID != selected.Proxy.ContainerID || !actual.Observation.Converged(transition.After.Generation) ||
		actual.ConfigSHA256 != hex.EncodeToString(digest[:]) || daemon.activations != 1 || daemon.admissions != 1 {
		t.Fatalf("cutover published the wrong target or repeated a mutation: %+v", actual)
	}
	if replay, err := executor.ReconcileSwitch(t.Context(), selected, transition); err != nil || replay != actual ||
		daemon.activations != 1 ||
		daemon.admissions != 1 {
		t.Fatalf("acknowledged cutover did not replay by observation: %+v, %v", replay, err)
	}
}

// QA BAK-24. The saved manifest can be renamed before Envoy's restart CDS
// file. Only a fresh admission of the same captured transition can repair it.
func TestInterruptedEndpointWriteCanBeReconciledWithoutGuessing(t *testing.T) {
	executor, daemon, selected, transition := fixture(t)
	parts := bytes.SplitN(daemon.before, []byte{'\n'}, 4)
	parts[0] = bytes.SplitN(daemon.after, []byte{'\n'}, 2)[0]
	daemon.current = bytes.Join(parts, []byte{'\n'})
	observed, err := executor.Inspect(t.Context(), selected, transition)
	if err != nil || observed.ActiveGeneration != transition.Before.Generation ||
		observed.RestartGeneration != transition.Before.Generation ||
		observed.SavedGeneration != transition.After.Generation ||
		observed.Converged(transition.After.Generation) {
		t.Fatalf("mixed files were misreported as a published route: %+v, %v", observed, err)
	}
	parts[2] = bytes.SplitN(daemon.after, []byte{'\n'}, 4)[2]
	daemon.current = bytes.Join(parts, []byte{'\n'})
	observed, err = executor.Inspect(t.Context(), selected, transition)
	if err != nil || observed.ActiveGeneration != transition.Before.Generation ||
		observed.RestartGeneration != transition.After.Generation ||
		observed.Converged(transition.After.Generation) {
		t.Fatalf("restart files were mistaken for Envoy's live route: %+v, %v", observed, err)
	}
	replayCtx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	if replay, err := executor.ReconcileSwitch(replayCtx, selected, transition); err == nil ||
		replay.ConfigSHA256 != "" || daemon.activations != 0 || daemon.admissions != 0 {
		t.Fatalf("mixed state replay attempted a mutation: %+v, %v", replay, err)
	}
	if actual, err := executor.Switch(t.Context(), selected, transition, daemon.record); err != nil ||
		!actual.Observation.Converged(transition.After.Generation) {
		t.Fatalf("authorized replay did not settle the exact known transition: %+v, %v", actual, err)
	}
	rollback := transition
	rollback.Before, rollback.After = transition.After, transition.Before
	if _, err := rollback.Seal(); err == nil {
		t.Fatal("rollback reused an old endpoint generation")
	}
	rollback.After.Generation = rollback.Before.Generation + 1
	if _, err := rollback.Seal(); err != nil {
		t.Fatalf("authorized rollback could not allocate a new generation for the original target: %v", err)
	}
}

// QA BAK-23/24. A duplicate consumer alias can bypass the proxy. Replaced
// runtime identity, an unknown manifest, and denied admission also fail closed.
func TestManagedSwitchRejectsAliasCollisionDriftAndDeniedAdmission(t *testing.T) {
	for _, test := range []struct {
		name   string
		modify func(*fakeDaemon)
	}{
		{"duplicate consumer alias", func(daemon *fakeDaemon) { daemon.addDuplicateAlias() }},
		{"changed destination container start", func(daemon *fakeDaemon) {
			daemon.containers[daemon.selection.Destination.ContainerID].State.StartedAt = time.Time{}.Format(time.RFC3339Nano)
		}},
		{"reconnected destination endpoint at same address", func(daemon *fakeDaemon) {
			network := daemon.networks[daemon.selection.UpstreamNetwork.DockerID]
			member := network.Containers[daemon.selection.Destination.ContainerID]
			member.EndpointID = strings.Repeat("9", 64)
			network.Containers[daemon.selection.Destination.ContainerID] = member
			daemon.containers[daemon.selection.Destination.ContainerID].NetworkSettings.Networks[network.Name].EndpointID = member.EndpointID
		}},
		{"foreign restart file", func(daemon *fakeDaemon) {
			parts := bytes.SplitN(daemon.before, []byte{'\n'}, 4)
			parts[2] = []byte(`{"unexpected":true}`)
			daemon.current = bytes.Join(parts, []byte{'\n'})
		}},
		{"unknown live route", func(daemon *fakeDaemon) {
			foreign := daemon.transition.After
			foreign.Upstream = netip.MustParseAddr("10.92.2.6")
			parts := bytes.SplitN(daemon.before, []byte{'\n'}, 4)
			parts[3] = bytes.SplitN(envoyFrame(daemon.t, daemon.transition.Port, foreign), []byte{'\n'}, 4)[3]
			daemon.current = bytes.Join(parts, []byte{'\n'})
		}},
		{"denied admission", func(daemon *fakeDaemon) { daemon.admissionError = errors.New("checkpoint denied") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			executor, daemon, selected, transition := fixture(t)
			test.modify(daemon)
			if result, err := executor.Switch(t.Context(), selected, transition, daemon.record); err == nil ||
				result.ConfigSHA256 != "" ||
				daemon.activations != 0 {
				t.Fatalf("invalid transition applied: %+v, %v", result, err)
			}
		})
	}
}

type fakeDaemon struct {
	t                               *testing.T
	selection                       Selection
	transition                      backingendpoint.ManagedTransition
	containers                      map[string]container.InspectResponse
	networks                        map[string]network.Inspect
	before, after, current          []byte
	admissions, activations         int
	admissionError, activationError error
	managedToolsError               error
	afterObservation                func(*fakeDaemon)
}

func (daemon *fakeDaemon) ContainerInspect(
	_ context.Context,
	id string,
	_ client.ContainerInspectOptions,
) (client.ContainerInspectResult, error) {
	value, ok := daemon.containers[id]
	if !ok {
		daemon.t.Fatalf("unexpected container inspection: %s", id)
	}
	return client.ContainerInspectResult{Container: value}, nil
}

func (daemon *fakeDaemon) NetworkInspect(
	_ context.Context,
	id string,
	_ client.NetworkInspectOptions,
) (client.NetworkInspectResult, error) {
	value, ok := daemon.networks[id]
	if !ok {
		daemon.t.Fatalf("unexpected network inspection: %s", id)
	}
	return client.NetworkInspectResult{Network: value}, nil
}

func (daemon *fakeDaemon) ContainerList(
	_ context.Context,
	options client.ContainerListOptions,
) (client.ContainerListResult, error) {
	if !options.All {
		daemon.t.Fatal("private bridge census omitted stopped containers")
	}
	items := make([]container.Summary, 0, len(daemon.containers))
	for id, selected := range daemon.containers {
		networkSettings := selected.NetworkSettings
		item := container.Summary{ID: id}
		if selected.HostConfig != nil {
			item.HostConfig.NetworkMode = string(selected.HostConfig.NetworkMode)
		}
		if networkSettings != nil {
			item.NetworkSettings = &container.NetworkSettingsSummary{Networks: networkSettings.Networks}
		}
		items = append(items, item)
	}
	return client.ContainerListResult{Items: items}, nil
}

func (daemon *fakeDaemon) Close() error { return nil }

func (daemon *fakeDaemon) record(
	_ context.Context,
	selected Selection,
	transition backingendpoint.ManagedTransition,
) error {
	if selected != daemon.selection || transition != daemon.transition {
		daemon.t.Fatal("checkpoint did not carry exact selected runtime and transition")
	}
	daemon.admissions++
	return daemon.admissionError
}

func (daemon *fakeDaemon) Run(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
	if options.Name != "docker" || !options.ReplaceEnv || len(options.Args) < 4 ||
		options.Args[0] != "--host="+dockerHost {
		daemon.t.Fatal("proxy executor selected an unexpected Docker runtime")
	}
	if len(options.Stdin) == 0 {
		check := []string{
			"container",
			"exec",
			"--user",
			"envoy",
			daemon.selection.Proxy.ContainerID,
			"sh",
			"-ec",
			checkManagedSwitchTools,
		}
		if slices.Equal(options.Args[1:], check) {
			return runner.Result{}, daemon.managedToolsError
		}
		want := []string{
			"container",
			"exec",
			daemon.selection.Proxy.ContainerID,
			"sh",
			"-ec",
			serviceproxy.EnvoyObservation,
		}
		if !slices.Equal(options.Args[1:], want) {
			daemon.t.Fatal("proxy executor selected an unexpected readback")
		}
		observed := bytes.Clone(daemon.current)
		if daemon.afterObservation != nil {
			daemon.afterObservation(daemon)
		}
		return runner.Result{Stdout: observed}, nil
	}
	sealed, err := daemon.transition.Seal()
	if err != nil {
		daemon.t.Fatal(err)
	}
	activation, err := sealed.PrepareActivation()
	if err != nil {
		daemon.t.Fatal(err)
	}
	want := append(
		[]string{"container", "exec", "--interactive", "--user", "envoy", daemon.selection.Proxy.ContainerID},
		activation.Command...)
	if daemon.admissions != 1 || daemon.admissionError != nil || !bytes.Equal(options.Stdin, activation.Input) ||
		!slices.Equal(options.Args[1:], want) {
		daemon.t.Fatal("proxy mutation differed from durable admission")
	}
	daemon.activations++
	daemon.current = daemon.after
	return runner.Result{}, daemon.activationError
}

func (*fakeDaemon) Stream(context.Context, runner.RunCmdOpts, func(bool, string)) (runner.Result, error) {
	return runner.Result{}, errors.New("unexpected stream")
}

func (daemon *fakeDaemon) addDuplicateAlias() {
	consumer := daemon.networks[daemon.selection.ConsumerNetwork.DockerID]
	containerID := strings.Repeat("9", 64)
	ip := netip.MustParseAddr("10.92.1.7")
	endpoint := &network.EndpointSettings{NetworkID: consumer.ID, EndpointID: strings.Repeat("8", 64), IPAddress: ip,
		DNSNames: []string{backingendpoint.New(daemon.transition.ServiceID)}}
	daemon.containers[containerID] = container.InspectResponse{
		ID: containerID,
		NetworkSettings: &container.NetworkSettings{
			Networks: map[string]*network.EndpointSettings{consumer.Name: endpoint},
		},
	}
	consumer.Containers[containerID] = network.EndpointResource{
		EndpointID:  endpoint.EndpointID,
		IPv4Address: netip.PrefixFrom(ip, 24),
	}
}

func fixture(t *testing.T) (*Executor, *fakeDaemon, Selection, backingendpoint.ManagedTransition) {
	t.Helper()
	at := time.Date(2026, 12, 6, 19, 30, 0, 123, time.UTC)
	fixedID := func(kind ids.Kind, seed int64) string { return ids.NewAt(kind, at, seed) }
	selected := Selection{
		ProjectID: fixedID(ids.KindProject, 1), EnvironmentID: fixedID(ids.KindEnvironment, 2),
		Proxy: Runtime{ContainerID: strings.Repeat("a", 64), ImageID: "sha256:" + strings.Repeat("b", 64),
			StartedAt: at, ServiceID: fixedID(ids.KindService, 3), ComposeName: "proxy", AppliedPlanID: fixedID(ids.KindPlan, 4), RenderGeneration: 1},
		Destination: Runtime{ContainerID: strings.Repeat("c", 64), ImageID: "sha256:" + strings.Repeat("d", 64),
			StartedAt: at, ServiceID: fixedID(ids.KindService, 5), ComposeName: "replacement", AppliedPlanID: fixedID(ids.KindPlan, 6), RenderGeneration: 2},
		DestinationEndpointID: strings.Repeat("3", 64),
		ConsumerNetwork:       Network{ID: fixedID(ids.KindNetwork, 7), DockerID: strings.Repeat("e", 64)},
		ConsumerEndpointID:    strings.Repeat("1", 64), ConsumerIP: netip.MustParseAddr("10.92.1.2"),
		UpstreamNetwork: Network{ID: fixedID(ids.KindNetwork, 8), DockerID: strings.Repeat("f", 64)},
	}
	transition := backingendpoint.ManagedTransition{
		ServiceID: fixedID(ids.KindService, 9), Port: 3306,
		Before: backingendpoint.ManagedRoute{
			ReleaseID:  fixedID(ids.KindDeployment, 10),
			Generation: 13,
			Upstream:   netip.MustParseAddr("10.92.2.3"),
		},
		After: backingendpoint.ManagedRoute{
			ReleaseID:  fixedID(ids.KindDeployment, 11),
			Generation: 14,
			Upstream:   netip.MustParseAddr("10.92.2.4"),
		},
	}
	ownerLabels := func(kind string) map[string]string {
		return map[string]string{"com.groundplane.managed": "true", "com.groundplane.kind": kind,
			"com.groundplane.project-id": selected.ProjectID, "com.groundplane.environment-id": selected.EnvironmentID}
	}
	makeNetwork := func(identity Network, internal bool) network.Inspect {
		name, err := networkname.New(identity.ID)
		if err != nil {
			t.Fatal(err)
		}
		return network.Inspect{
			Network: network.Network{ID: identity.DockerID, Name: name, Scope: "local", Driver: "bridge",
				Internal: internal, Labels: ownerLabels("network")},
			Containers: map[string]network.EndpointResource{},
		}
	}
	consumer, upstream := makeNetwork(selected.ConsumerNetwork, false), makeNetwork(selected.UpstreamNetwork, true)
	attach := func(net network.Inspect, runtime Runtime, endpointID string, ip netip.Addr, alias ...string) *network.EndpointSettings {
		net.Containers[runtime.ContainerID] = network.EndpointResource{
			EndpointID:  endpointID,
			IPv4Address: netip.PrefixFrom(ip, 24),
		}
		return &network.EndpointSettings{NetworkID: net.ID, EndpointID: endpointID, IPAddress: ip, Aliases: alias}
	}
	proxyConsumer := attach(
		consumer,
		selected.Proxy,
		selected.ConsumerEndpointID,
		selected.ConsumerIP,
		backingendpoint.New(transition.ServiceID),
	)
	proxyUpstream := attach(upstream, selected.Proxy, strings.Repeat("2", 64), netip.MustParseAddr("10.92.2.2"))
	destination := attach(upstream, selected.Destination, selected.DestinationEndpointID, transition.After.Upstream)
	makeRuntime := func(identity Runtime, endpoints map[string]*network.EndpointSettings) container.InspectResponse {
		labels := ownerLabels("service")
		labels["com.groundplane.service-id"], labels["com.groundplane.plan-id"] = identity.ServiceID, identity.AppliedPlanID
		labels["com.groundplane.render-generation"] = strconv.FormatUint(identity.RenderGeneration, 10)
		labels["com.docker.compose.project"], labels["com.docker.compose.service"] = "gp-"+strings.ToLower(
			selected.EnvironmentID,
		), identity.ComposeName
		return container.InspectResponse{
			ID: identity.ContainerID, Image: identity.ImageID, Config: &container.Config{Labels: labels},
			HostConfig: &container.HostConfig{}, NetworkSettings: &container.NetworkSettings{Networks: endpoints},
			State: &container.State{
				Status:    container.StateRunning,
				Running:   true,
				Pid:       42,
				StartedAt: identity.StartedAt.Format(time.RFC3339Nano),
			},
		}
	}
	before, after := envoyFrame(t, transition.Port, transition.Before), envoyFrame(t, transition.Port, transition.After)
	daemon := &fakeDaemon{
		t: t, selection: selected, transition: transition, before: before, after: after, current: before,
		networks: map[string]network.Inspect{consumer.ID: consumer, upstream.ID: upstream},
		containers: map[string]container.InspectResponse{
			selected.Proxy.ContainerID: makeRuntime(
				selected.Proxy,
				map[string]*network.EndpointSettings{consumer.Name: proxyConsumer, upstream.Name: proxyUpstream},
			),
			selected.Destination.ContainerID: makeRuntime(
				selected.Destination,
				map[string]*network.EndpointSettings{upstream.Name: destination},
			),
		},
	}
	return &Executor{docker: daemon, commands: daemon}, daemon, selected, transition
}

func envoyFrame(t *testing.T, port uint16, route backingendpoint.ManagedRoute) []byte {
	t.Helper()
	manifest, err := backingendpoint.RenderManagedProxy(route.ReleaseID, route.Generation, port, route.Upstream)
	if err != nil {
		t.Fatal(err)
	}
	source, err := serviceproxy.PrepareRuntimeSource(serviceproxy.Envoy, manifest)
	if err != nil {
		t.Fatal(err)
	}
	var bootstrap struct {
		Static struct {
			Listeners []json.RawMessage `json:"listeners"`
		} `json:"static_resources"`
	}
	var discovery struct {
		Resources []json.RawMessage `json:"resources"`
		Version   string            `json:"version_info"`
	}
	if json.Unmarshal(source.Bootstrap, &bootstrap) != nil || len(bootstrap.Static.Listeners) != 1 ||
		json.Unmarshal(source.Discovery, &discovery) != nil || len(discovery.Resources) != 1 {
		t.Fatal("failed to create a one-listener Envoy readback fixture")
	}
	listener := `{"@type":"type.googleapis.com/envoy.config.listener.v3.Listener",` + string(
		bootstrap.Static.Listeners[0][1:],
	)
	body := fmt.Sprintf(
		`{"configs":[{"@type":"type.googleapis.com/envoy.admin.v3.ClustersConfigDump","version_info":%q,"dynamic_active_clusters":[{"version_info":%q,"cluster":%s}]},{"@type":"type.googleapis.com/envoy.admin.v3.ListenersConfigDump","static_listeners":[{"listener":%s}]}]}`,
		discovery.Version,
		discovery.Version,
		discovery.Resources[0],
		listener,
	)
	admin := fmt.Appendf(nil, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	return bytes.Join([][]byte{manifest, source.Bootstrap, source.Discovery, admin}, []byte{'\n'})
}
