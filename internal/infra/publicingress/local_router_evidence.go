package publicingress

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/moby/moby/client"
	"google.golang.org/protobuf/proto"
)

func (local *Local) verifyRouteRouter(
	ctx context.Context,
	engine *client.Client,
	route ingressexecution.NetworkRoute,
	router ingressexecution.EnvironmentRouterRuntime,
	verified map[string]ingressexecution.EnvironmentRouterRuntime,
) error {
	if router.HostID != local.config.HostID {
		return conflict("public ingress router evidence is outside the Route's Environment and Host")
	}
	target, err := selectRouteRouter(route.EnvironmentID, router)
	if err != nil {
		return err
	}
	if previous, found := verified[router.ComponentID]; found {
		if !sameRouterRuntime(previous, router) {
			return conflict("public ingress contains conflicting router runtime evidence")
		}
		return nil
	}
	bounded, cancel := context.WithTimeout(ctx, dockerTimeout)
	defer cancel()
	if _, err := verifyEnvironmentRouter(bounded, target, engine, local.runner, probeTCP); err != nil {
		return err
	}
	verified[router.ComponentID] = router
	return nil
}

func sameRouterRuntime(left, right ingressexecution.EnvironmentRouterRuntime) bool {
	return left.HostID == right.HostID && left.ComponentID == right.ComponentID &&
		left.ManagedServiceID == right.ManagedServiceID && left.PrimaryZoneID == right.PrimaryZoneID &&
		left.Listener == right.Listener && left.ConfigurationSHA256 == right.ConfigurationSHA256 &&
		proto.Equal(left.Artifact, right.Artifact) && proto.Equal(left.RemoteTarget, right.RemoteTarget)
}
