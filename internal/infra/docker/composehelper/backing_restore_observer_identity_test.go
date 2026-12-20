package composehelper

import (
	"fmt"
	"strings"
	"testing"
)

func TestPostgresRestoreObserverBindsInstalledAgentContainer(t *testing.T) {
	first, second := strings.Repeat("a", 64), strings.Repeat("b", 64)
	bind := func(id, filename string) string {
		return fmt.Sprintf("286 270 254:0 /var/lib/docker/containers/%s/%s /etc/%s rw,relatime - ext4 /dev/vda rw\n",
			id, filename, filename)
	}
	container, err := postgresRollbackObserverContainer(
		strings.NewReader(bind(first, "hostname") + bind(first, "hosts")),
	)
	if err != nil || container != first {
		t.Fatalf("Docker bind roots did not identify Agent container: %q, %v", container, err)
	}
	for _, invalid := range []string{
		bind(first, "hostname") + bind(second, "hosts"),
		bind(first, "hostname"),
		bind(first, "hostname") + bind(first, "hosts") + bind(first, "hosts"),
	} {
		if _, err := postgresRollbackObserverContainer(strings.NewReader(invalid)); err == nil {
			t.Fatal("foreign, incomplete, or ambiguous Agent bind roots passed")
		}
	}
	observer := postgresRollbackObserver{
		ContainerID: first,
		Hostname:    "qa-database-host",
		AgentID:     "enrolled-agent",
		Image:       "approved-image",
	}
	member := postgresRollbackTopologyMember{
		ID:       first,
		Hostname: observer.Hostname,
		AgentID:  observer.AgentID,
		Image:    observer.Image,
		Mode:     "host",
		Running:  true,
		Managed:  "true",
		Kind:     "agent",
		Name:     "/groundplane-agent",
	}
	if !exactDormantRetirementObserver(member, observer) {
		t.Fatal("the enrolled Agent with a configured host name was rejected")
	}
	member.ID = second
	if exactDormantRetirementObserver(member, observer) {
		t.Fatal("another container using the same hostname and metadata passed")
	}
}
