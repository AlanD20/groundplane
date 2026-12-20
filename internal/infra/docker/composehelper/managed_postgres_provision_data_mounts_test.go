package composehelper

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestManagedProvisionDataRetentionRequiresDetachedHostPath(t *testing.T) {
	const root = "/var/lib/groundplane/vol"
	const data = root + "/platform/project/environment/data"
	id := strings.Repeat("a", 64)
	observer := postgresRollbackObserver{
		ContainerID: id,
		Hostname:    "observer",
		AgentID:     "agent-a",
		Image:       "image",
		VolumeRoot:  root,
	}
	actor := workexecution.Identity{AgentID: observer.AgentID, Generation: 4}
	agentLabels := map[string]string{"com.groundplane.managed": "true", "com.groundplane.kind": "agent",
		"com.groundplane.agent-id": "agent-a", "com.groundplane.agent-generation": "1"}
	for _, trial := range []struct {
		name        string
		container   string
		labels      map[string]string
		mount       map[string]any
		device      string
		wantBlocked bool
	}{
		{"current Agent root", "/groundplane-agent", agentLabels, map[string]any{"Type": "bind", "Source": root, "Destination": root, "RW": true}, "", false},
		{"foreign parent bind", "/other", nil, map[string]any{"Type": "bind", "Source": root}, "", true},
		{"sibling bind", "/other", nil, map[string]any{"Type": "bind", "Source": data + "-other"}, "", false},
		{"named bind alias", "/other", nil, map[string]any{"Type": "volume", "Name": "alias"}, data, true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			inspect, err := json.Marshal(map[string]any{
				"ID": id, "Name": trial.container, "Labels": trial.labels, "Mounts": []map[string]any{trial.mount},
				"AgentID": trial.labels["com.groundplane.agent-id"], "Managed": trial.labels["com.groundplane.managed"],
				"Kind": trial.labels["com.groundplane.kind"], "Hostname": observer.Hostname, "Image": observer.Image, "Mode": "host", "Running": true,
			})
			if err != nil {
				t.Fatal(err)
			}
			docker := runner.NewFake()
			docker.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
				switch call.Args[0] + " " + call.Args[1] {
				case "container ls":
					return runner.Result{Stdout: []byte(id)}, nil
				case "container inspect":
					return runner.Result{Stdout: append([]byte(nil), inspect...)}, nil
				case "volume inspect":
					result, err := json.Marshal(
						map[string]any{"Name": "alias", "Options": map[string]string{"device": trial.device}},
					)
					return runner.Result{Stdout: result}, err
				default:
					t.Fatalf("unexpected Docker request %v", call.Args)
					return runner.Result{}, nil
				}
			}
			custody := postgresDataMountCustody{observer: observer, actor: actor, paths: []string{data}}
			if err := verifyPostgresDataMountCustody(t.Context(), docker, custody); (err != nil) != trial.wantBlocked {
				t.Fatalf("unexpected detach verification: %v", err)
			}
		})
	}
}
