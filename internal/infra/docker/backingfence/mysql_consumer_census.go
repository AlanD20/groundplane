package backingfence

import (
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
)

func matchesMySQLReviewedConsumer(entry container.InspectResponse, observed network.Inspect,
	reviewed []executionplan.MySQLFenceConsumer,
) bool {
	if entry.ID == "" || entry.Config == nil || entry.State == nil || !entry.State.Running ||
		entry.NetworkSettings == nil {
		return false
	}
	member, found := observed.Containers[entry.ID]
	endpoint := entry.NetworkSettings.Networks[observed.Name]
	if !found || !lowerHexID(member.EndpointID) || endpoint == nil || endpoint.NetworkID != observed.ID ||
		endpoint.EndpointID != member.EndpointID || !member.IPv4Address.Addr().Is4() || endpoint.IPAddress != member.IPv4Address.Addr() {
		return false
	}
	labels := entry.Config.Labels
	if labels["com.groundplane.managed"] != "true" || labels["com.groundplane.kind"] != "service" ||
		labels["com.groundplane.component-id"] != "" || labels["com.docker.compose.oneoff"] != "False" {
		return false
	}
	return slices.ContainsFunc(reviewed, func(owner executionplan.MySQLFenceConsumer) bool {
		return labels["com.groundplane.tenant-id"] == owner.TenantID &&
			labels["com.groundplane.project-id"] == owner.ProjectID &&
			labels["com.groundplane.environment-id"] == owner.EnvironmentID &&
			labels["com.groundplane.service-id"] == owner.ServiceID &&
			labels["com.docker.compose.project"] == "gp-"+strings.ToLower(owner.EnvironmentID)
	})
}

func sameMySQLConsumerMembers(before, after network.Inspect) bool {
	if before.ID != after.ID || before.Name != after.Name || len(before.Containers) != len(after.Containers) {
		return false
	}
	for id, member := range before.Containers {
		next, ok := after.Containers[id]
		if !ok || member.EndpointID != next.EndpointID || member.IPv4Address != next.IPv4Address ||
			member.IPv6Address != next.IPv6Address || !slices.Equal(member.MacAddress, next.MacAddress) {
			return false
		}
	}
	return true
}

func mysqlCheckedConsumerMembers(consumer network.Inspect, database string, checked []string) bool {
	count := len(checked)
	if database != "" {
		if _, ok := consumer.Containers[database]; !ok {
			return false
		}
		count++
	}
	if len(consumer.Containers) != count {
		return false
	}
	for _, id := range checked {
		if _, ok := consumer.Containers[id]; !ok || id == database {
			return false
		}
	}
	return true
}
