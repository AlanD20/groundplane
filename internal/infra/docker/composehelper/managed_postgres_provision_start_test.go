package composehelper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestManagedProvisionStartRecoversExactPrimaryWithoutRedispatch(t *testing.T) {
	primaryID, proxyID := strings.Repeat("a", 64), strings.Repeat("b", 64)
	admitted := time.Now().UTC().Add(-time.Second)
	startedAt := admitted.Add(time.Millisecond)
	spec := managedPostgresDormantSpec{
		consumer: ensuredNetwork{Name: "clients"},
		upstream: ensuredNetwork{Name: "upstream"},
	}
	created := &dormantPostgresState{Status: "created"}
	primary := managedProvisionContainer{
		dormantPostgresContainer: dormantPostgresContainer{ID: primaryID, Network: spec.upstream.Name, State: created},
	}
	proxy := managedProvisionContainer{
		dormantPostgresContainer: dormantPostgresContainer{ID: proxyID, Network: spec.consumer.Name, State: created},
	}
	grant := ManagedPostgresProvisionStartGrant{
		Action:      ManagedPostgresStartPrimary,
		ContainerID: primaryID,
		Revision:    12,
		AdmittedAt:  admitted,
	}
	commands := runner.NewFake()
	starts := 0
	commands.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
		if !slices.Equal(call.Args, []string{"container", "start", primaryID}) {
			t.Fatalf("unexpected Docker start %v", call.Args)
		}
		starts++
		primary.State = &dormantPostgresState{
			Status:    "running",
			Running:   true,
			PID:       50,
			StartedAt: startedAt,
			Health:    &struct{ Status string }{Status: "healthy"},
		}
		primary.SandboxID = "assigned-sandbox"
		primary.Networks = map[string]*dormantPostgresEndpoint{
			spec.upstream.Name: {EndpointID: strings.Repeat("c", 64)},
		}
		return runner.Result{}, errors.New("Docker started the primary but its reply was lost")
	}
	inspect := func(context.Context) (managedProvisionRuntime, error) {
		return managedProvisionRuntime{primary: primary, proxy: proxy}, nil
	}
	result, err := dispatchManagedProvisionStart(
		t.Context(),
		postgresRollbackAgentRunner{Runner: commands},
		spec,
		grant,
		nil,
		inspect,
	)
	if err != nil || starts != 1 || result.ContainerID != primaryID || !result.StartedAt.Equal(startedAt) {
		t.Fatalf("lost Docker reply did not reopen the started primary: %+v, %v", result, err)
	}
	grant.ReplayOnly, grant.Recorded = true, &result
	reopened, err := dispatchManagedProvisionStart(
		t.Context(),
		postgresRollbackAgentRunner{Runner: commands},
		spec,
		grant,
		nil,
		inspect,
	)
	if err != nil || reopened != result || starts != 1 {
		t.Fatalf("replay changed the saved receipt or repeated Docker start: %+v, %v", reopened, err)
	}
	primary.State.StartedAt = startedAt.Add(time.Millisecond)
	if _, err := dispatchManagedProvisionStart(t.Context(), postgresRollbackAgentRunner{Runner: commands}, spec, grant, nil, inspect); err == nil ||
		starts != 1 {
		t.Fatal("replay adopted a different process generation on the same container")
	}
	primary.State = created
	primary.SandboxID, primary.Networks = "", nil
	if _, err := dispatchManagedProvisionStart(t.Context(), postgresRollbackAgentRunner{Runner: commands}, spec, grant, nil, inspect); err == nil ||
		starts != 1 {
		t.Fatal("replay redispatched a consumed grant after Docker returned an unstarted container")
	}
	activateProxy := ManagedPostgresProvisionStartGrant{
		Action:      ManagedPostgresStartProxy,
		ContainerID: proxyID,
		Revision:    15,
		AdmittedAt:  time.Now().UTC(),
	}
	if _, err := dispatchManagedProvisionStart(t.Context(), postgresRollbackAgentRunner{Runner: commands}, spec, activateProxy, &result, inspect); err == nil ||
		starts != 1 {
		t.Fatal("proxy started while the approved primary was no longer serving")
	}
}
