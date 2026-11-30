package componentwork

import (
	"context"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/routes"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (capture Capture) matchRouter(input *agentpb.ComponentWorkInput) error {
	router := capture.Router
	if router == nil {
		return nil
	}
	if router.Validate() != nil || !capture.Candidate.Desired.Kind.IsEnvironmentProxy() ||
		router.EnvironmentID != input.EnvironmentId || router.ComponentID != input.ComponentId {
		return conflict("router observation differs from captured Component work")
	}
	if router.Provider == (routes.ProviderObservation{}) {
		if !input.Remove && provableManagedRouter(capture.Candidate) {
			return conflict("managed router observation is missing its configuration authority")
		}
		return nil
	}
	action := input.GetConfigurationAction()
	readRevision := capture.Configuration.ReadRevision
	if direct := capture.Route; direct != nil {
		readRevision = direct.Provider.InputRevision
		member, found := router.Lookup(direct.Record.Desired.ID)
		expected := routes.RouterRoute{Desired: direct.Record.Desired, Generation: direct.Record.DesiredGeneration}
		if direct.Provider != router.Provider || found == direct.Remove || found && member != expected {
			return conflict("managed router observation differs from the direct Route operation")
		}
	}
	if input.Remove || action == nil || !provableManagedRouter(capture.Candidate) ||
		readRevision > capture.Configuration.ReadRevision || router.Provider.InputRevision != readRevision ||
		router.Provider.InputGeneration != input.RenderGeneration ||
		router.Provider.DefinitionDigest != hex.EncodeToString(action.DefinitionDigest) ||
		router.Provider.CatalogDigest != hex.EncodeToString(action.CatalogDigest) ||
		router.ConfigurationSHA256 != hex.EncodeToString(action.ArtifactDigest) {
		return conflict("router observation differs from the managed configuration")
	}
	return nil
}

func routerCaptureKey(workID string) string { return InputPrefix(workID) + "router-observation" }

func (repository *InputRepository) loadRouterCapture(ctx context.Context, view workqueue.View,
	inputRevision int64,
) (*routes.RouterObservation, keyvalue.Condition, error) {
	key := routerCaptureKey(view.Item.Item.ID)
	read, err := repository.read(ctx, []string{key}, view.ReadRevision)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil { // Inputs prepared by previous Controllers may still settle.
		return nil, keyvalue.Condition{Key: key}, nil
	}
	if value.ModRevision != inputRevision || value.Key != key {
		return nil, keyvalue.Condition{}, conflict("Blueprint router observation was not captured with its Work input")
	}
	observation, err := routes.DecodeRouterObservation(value.Value)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	return &observation, keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}

func (repository *InputRepository) settleRouter(ctx context.Context, view workqueue.View,
	observation *routes.RouterObservation,
) (workqueue.Change, error) {
	if observation == nil {
		return workqueue.Change{}, nil
	}
	key := routes.RouterObservationKey(observation.EnvironmentID)
	read, err := repository.read(ctx, []string{key}, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	if existing := read.Values[0]; existing != nil {
		prior, err := routes.DecodeRouterObservation(existing.Value)
		if err != nil || prior.EnvironmentID != observation.EnvironmentID {
			return workqueue.Change{}, conflict("Blueprint router observation belongs to another Environment")
		}
	}
	value, err := routes.EncodeRouterObservation(*observation)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: key, ModRevision: keyvalue.RevisionOf(read.Values[0])}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}, nil
}
