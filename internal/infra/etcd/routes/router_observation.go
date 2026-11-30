package routes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type observationReader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

// RouterObservation records a complete Blueprint router acknowledgement in
// one write. Empty membership supersedes an earlier serving configuration.
type RouterObservation struct {
	EnvironmentID       string              `json:"environment_id"`
	ComponentID         string              `json:"component_id"`
	Provider            ProviderObservation `json:"provider"`
	ConfigurationSHA256 string              `json:"configuration_sha256,omitempty"`
	Routes              []RouterRoute       `json:"routes,omitempty"`
}

type RouterRoute struct {
	ID               string `json:"id"`
	Generation       uint64 `json:"generation"`
	DefinitionSHA256 string `json:"definition_sha256"`
}

func NewRouterRoute(desired core.Route, generation uint64) (RouterRoute, error) {
	if ids.Validate(ids.KindRoute, desired.ID) != nil ||
		ids.Validate(ids.KindService, desired.TargetServiceID) != nil ||
		desired.Validate() != nil ||
		generation == 0 {
		return RouterRoute{}, recordcodec.CorruptRecord()
	}
	// Route is the closed desired definition. Its typed JSON has deterministic
	// field order and contains no runtime observation or generation fields.
	definition, err := json.Marshal(desired)
	if err != nil {
		return RouterRoute{}, err
	}
	digest := sha256.Sum256(definition)
	return RouterRoute{ID: desired.ID, Generation: generation, DefinitionSHA256: hex.EncodeToString(digest[:])}, nil
}

func (route RouterRoute) Matches(desired core.Route, generation uint64) bool {
	expected, err := NewRouterRoute(desired, generation)
	return err == nil && route == expected
}

func (observation RouterObservation) Lookup(routeID string) (RouterRoute, bool) {
	index, found := slices.BinarySearchFunc(observation.Routes, routeID, func(route RouterRoute, id string) int {
		return strings.Compare(route.ID, id)
	})
	if !found {
		return RouterRoute{}, false
	}
	return observation.Routes[index], true
}

func RouterObservationKey(environmentID string) string {
	return "/v1/records/environment-router-route-digests/" + environmentID
}

func (observation RouterObservation) Validate() error {
	if ids.Validate(ids.KindEnvironment, observation.EnvironmentID) != nil ||
		ids.Validate(ids.KindComponent, observation.ComponentID) != nil {
		return recordcodec.CorruptRecord()
	}
	if observation.Provider == (ProviderObservation{}) {
		if len(observation.Routes) != 0 || observation.ConfigurationSHA256 != "" {
			return recordcodec.CorruptRecord()
		}
		return nil
	}
	if observation.Provider.ComponentID != observation.ComponentID ||
		ValidateProviderObservation(&observation.Provider) != nil ||
		!recordcodec.ValidSHA256(observation.ConfigurationSHA256) {
		return recordcodec.CorruptRecord()
	}
	var previous string
	for _, route := range observation.Routes {
		if ids.Validate(ids.KindRoute, route.ID) != nil || !recordcodec.ValidSHA256(route.DefinitionSHA256) ||
			route.Generation == 0 || route.Generation > observation.Provider.InputGeneration || route.ID <= previous {
			return recordcodec.CorruptRecord()
		}
		previous = route.ID
	}
	return nil
}

func EncodeRouterObservation(observation RouterObservation) ([]byte, error) {
	if err := observation.Validate(); err != nil {
		return nil, err
	}
	value, err := recordcodec.Encode("environment-router-route-digests", observation)
	if err != nil {
		return nil, err
	}
	if len(value) > keyvalue.MaximumBytes {
		clear(value)
		return nil, recordcodec.CorruptRecord()
	}
	return value, nil
}

func DecodeRouterObservation(raw []byte) (RouterObservation, error) {
	observation, err := recordcodec.Decode[RouterObservation](raw, "environment-router-route-digests")
	if err != nil {
		return RouterObservation{}, err
	}
	return observation, observation.Validate()
}

// ObservationSelection carries both keys needed to fence authority, even when
// one source was absent or superseded by a newer router acknowledgement.
type ObservationSelection struct {
	Observation         Observation
	Direct              keyvalue.Condition
	Router              keyvalue.Condition
	ConfigurationSHA256 string
	DefinitionChanged   bool
}

func ReadSelectedObservation(ctx context.Context, store observationReader, environmentID string,
	desired core.Route, generation uint64, revision int64,
) (ObservationSelection, error) {
	directKey, routerKey := ObservationKey(desired.ID), RouterObservationKey(environmentID)
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{directKey, routerKey}, Revision: revision})
	if err != nil {
		return ObservationSelection{}, err
	}
	if read == nil || len(read.Values) != 2 || read.ReadRevision != revision {
		return ObservationSelection{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	direct, router := read.Values[0], read.Values[1]
	for index, key := range []string{directKey, routerKey} {
		if entry := read.Values[index]; entry != nil &&
			(entry.Key != key || entry.ModRevision <= 0 || entry.ModRevision > revision) {
			return ObservationSelection{}, recordcodec.CorruptRecord()
		}
	}
	selected := ObservationSelection{
		Observation: Observation{Status: ObservedUnserved, DesiredGeneration: generation},
		Direct:      keyvalue.Condition{Key: directKey, ModRevision: keyvalue.RevisionOf(direct)},
		Router:      keyvalue.Condition{Key: routerKey, ModRevision: keyvalue.RevisionOf(router)},
	}
	if router != nil && selected.Router.ModRevision >= selected.Direct.ModRevision {
		record, err := DecodeRouterObservation(router.Value)
		if err != nil || record.EnvironmentID != environmentID {
			return ObservationSelection{}, recordcodec.CorruptRecord()
		}
		member, found := record.Lookup(desired.ID)
		if found && member.Matches(desired, generation) {
			selected.Observation.Status, selected.Observation.Provider = ObservedServed, record.Provider
			selected.ConfigurationSHA256 = record.ConfigurationSHA256
		} else if found {
			selected.DefinitionChanged = true
		}
		// A custom template carries no provable aggregate membership. Its direct
		// observation can still use the existing exact, individually settled row.
		if record.Provider != (ProviderObservation{}) || selected.Router.ModRevision > selected.Direct.ModRevision {
			return selected, nil
		}
	}
	if direct != nil {
		record, err := DecodeObservation(direct.Value)
		if err != nil || record.EnvironmentID != environmentID || record.RouteID != desired.ID {
			return ObservationSelection{}, recordcodec.CorruptRecord()
		}
		if record.DesiredGeneration == generation {
			selected.Observation = record.Observation
		} else {
			selected.DefinitionChanged = true
		}
	}
	return selected, nil
}
