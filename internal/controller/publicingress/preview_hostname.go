package publicingress

import (
	"context"
	"maps"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

type PreviewHostname struct {
	HostID, EnvironmentID, RouteID, ServiceID, ReleaseID, Hostname string
	TargetPort                                                     uint16
}

// ReviewPreviewHostname uses the same native capture, claim and review token
// as ordinary Host Apply, with an additive hostname-only scope.
func (service *Service) ReviewPreviewHostname(ctx context.Context, target PreviewHostname,
	sourceRevision int64,
) (Preview, error) {
	if sourceRevision <= 0 || !dnsname.Valid(target.Hostname) || target.TargetPort == 0 ||
		ids.Validate(
			ids.KindHost,
			target.HostID,
		) != nil || ids.Validate(ids.KindEnvironment, target.EnvironmentID) != nil ||
		ids.Validate(ids.KindRoute, target.RouteID) != nil || ids.Validate(ids.KindService, target.ServiceID) != nil ||
		ids.Validate(ids.KindDeployment, target.ReleaseID) != nil {
		return Preview{}, conflict("preview hostname scope is incomplete")
	}
	state, err := service.repository.ReadAt(ctx, target.HostID, sourceRevision)
	if err != nil {
		return Preview{}, err
	}
	if err := available(state); err != nil {
		return Preview{}, err
	}
	if state.Applied == nil || state.Active == nil || !state.Applied.Matches(*state.Active) ||
		!state.Applied.Desired.Enabled || slices.Contains(state.Applied.Desired.RouteIDs, target.RouteID) {
		return Preview{}, conflict("preview requires an existing reviewed public listener and an unpublished Route")
	}
	desired := state.Applied.Desired
	desired.RouteIDs = append(slices.Clone(desired.RouteIDs), target.RouteID)
	item, guards, err := service.captureValidated(
		ctx,
		state,
		state.Revision,
		state.LastIssued+1,
		desired,
		func(plan edge.Plan) error {
			count := 0
			for _, route := range plan.Routes {
				if route.Source.ID == target.RouteID {
					count++
					if route.Source.Host != target.Hostname || route.Source.Path != "/" ||
						route.Source.Exposure != "public" ||
						route.Source.TargetServiceID != target.ServiceID ||
						route.Source.TargetPort != target.TargetPort ||
						route.EnvironmentID != target.EnvironmentID ||
						route.Endpoint.ReleaseID != target.ReleaseID {
						return conflict("review did not capture the exact preview Route and serving Release")
					}
				}
			}
			if count != 1 {
				return conflict("review did not capture the approved preview Route")
			}
			return nil
		},
	)
	if err != nil {
		return Preview{}, err
	}
	if err := edge.ValidatePreviewHostnameDelta(
		state.Applied.Configuration,
		item.Configuration,
		target.Hostname,
		true,
	); err != nil {
		return Preview{}, err
	}
	expected := storage.Claim{Hostname: target.Hostname, EnvironmentID: target.EnvironmentID}
	if !slices.Contains(item.Claims, expected) ||
		slices.ContainsFunc(state.Applied.Claims, func(claim storage.Claim) bool {
			return claim.Hostname == target.Hostname
		}) ||
		!slices.Equal(
			state.Applied.Claims,
			slices.DeleteFunc(slices.Clone(item.Claims), func(claim storage.Claim) bool {
				return claim == expected
			}),
		) ||
		!unchangedPreviewPrivateBindings(state, item, target.Hostname) {
		return Preview{}, conflict("preview publication would alter an unrelated hostname or private binding")
	}
	item, change, err := service.prepareBeginChange(
		ctx,
		state,
		item,
		ids.New(ids.KindTask),
		guards,
		nil,
	)
	if err != nil {
		return Preview{}, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	return Preview{Revision: state.Revision, ReviewToken: item.ReviewToken, Desired: item.Desired}, nil
}

func unchangedPreviewPrivateBindings(state storage.State, item storage.Publication, hostname string) bool {
	before := ingressexecution.Receipt(*state.Active)
	after := ingressexecution.Receipt{RuntimeID: before.RuntimeID, Revision: item.Revision, Digest: item.Digest}
	return maps.Equal(previewPrivateBindings(state.Applied.PrivateEdge, before, hostname),
		previewPrivateBindings(item.PrivateEdge, after, hostname))
}

func previewPrivateBindings(update *ingressexecution.PrivateEdgeUpdate, capture ingressexecution.Receipt,
	except string,
) map[string]ingressexecution.PrivateEdgePublication {
	if update == nil {
		return nil
	}
	bindings := make(map[string]ingressexecution.PrivateEdgePublication)
	for _, binding := range update.Manifest.Publications {
		if binding.Capture == capture && binding.Origin.Host != except {
			binding.Capture = ingressexecution.Receipt{}
			bindings[binding.RouteKey] = binding
		}
	}
	return bindings
}
