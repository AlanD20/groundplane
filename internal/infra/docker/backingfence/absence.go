package backingfence

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

const absenceLimit = 30 * time.Second

type AbsenceNetwork struct {
	ID       string `json:"id"`
	DockerID string `json:"docker_id,omitempty"`
}

type AbsenceVolume struct {
	ID  string `json:"id"`
	Key string `json:"key"`
}

// AbsenceTarget describes one reviewed, currently unserved Backing Service.
// Candidate may already be prepared on a private bridge. No unapproved
// related runtime may exist, and no unexpected occupant may claim the alias.
type AbsenceTarget struct {
	ProjectID        string          `json:"project_id"`
	EnvironmentID    string          `json:"environment_id"`
	ServiceID        string          `json:"service_id"`
	PriorContainerID string          `json:"prior_container_id,omitempty"`
	ConsumerNetwork  AbsenceNetwork  `json:"consumer_network"`
	PrivateNetwork   AbsenceNetwork  `json:"private_network,omitzero"`
	RetainedVolumes  []AbsenceVolume `json:"retained_volumes,omitempty"`
	Candidate        *Target         `json:"candidate,omitempty"`
}

type AbsenceReceipt struct {
	ProjectID           string   `json:"project_id"`
	EnvironmentID       string   `json:"environment_id"`
	ServiceID           string   `json:"service_id"`
	PriorContainerID    string   `json:"prior_container_id,omitempty"`
	IsolatedCandidateID string   `json:"isolated_candidate_id,omitempty"`
	DormantCandidateID  string   `json:"dormant_candidate_id,omitempty"`
	ConsumerNetworkID   string   `json:"consumer_network_id"`
	ConsumerDockerID    string   `json:"consumer_docker_id,omitempty"`
	PrivateDockerID     string   `json:"private_docker_id,omitempty"`
	CheckedConsumerIDs  []string `json:"checked_consumer_ids"`
	ObservedVolumeIDs   []string `json:"observed_volume_ids"`
	InactiveProxyID     string   `json:"inactive_proxy_id,omitempty"`
	InactiveProxyEpoch  uint64   `json:"inactive_proxy_epoch,omitempty"`
}

// ProveAbsence inventories the local Docker resources under the caller's
// exclusive Backing Service lifecycle claim. A 404 for a known predecessor is
// only one input. It cannot certify absence if another generation, a data
// consumer, or an alias remains. This operation never mutates runtime state.
func (executor *Executor) ProveAbsence(ctx context.Context, target AbsenceTarget) (AbsenceReceipt, error) {
	return executor.proveAbsence(ctx, target, nil, nil)
}

func (executor *Executor) proveAbsence(ctx context.Context, target AbsenceTarget, managed *managedAbsence,
	direct *directCensusCandidate,
) (AbsenceReceipt, error) {
	if ctx == nil {
		return AbsenceReceipt{}, errs.New(
			errs.KindValidationFailed,
			"database absence census requires an execution context",
		)
	}
	volumeDir, err := validateAbsenceTarget(executor.volumeRoot, target)
	if err != nil {
		return AbsenceReceipt{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, absenceLimit)
	defer cancel()
	if target.PriorContainerID != "" {
		_, err := executor.docker.ContainerInspect(ctx, target.PriorContainerID, client.ContainerInspectOptions{})
		if !errdefs.IsNotFound(err) {
			return AbsenceReceipt{}, censusConflict(
				"captured database predecessor is still present or cannot be inspected",
				err,
			)
		}
	}
	consumer, err := executor.censusNetwork(ctx, target, target.ConsumerNetwork, false)
	if err != nil {
		return AbsenceReceipt{}, err
	}
	private := network.Inspect{}
	if target.PrivateNetwork != (AbsenceNetwork{}) {
		private, err = executor.censusNetwork(ctx, target, target.PrivateNetwork, true)
		if err != nil {
			return AbsenceReceipt{}, err
		}
	}
	var dormant *DormantCandidate
	var mysql *mysqlCensusSource
	if direct != nil {
		dormant = &direct.DormantCandidate
		mysql = direct.mysql
		if mysql != nil && direct.mysqlPrior == nil {
			var replacement string
			if direct.started != nil {
				replacement = dormant.ContainerID
			}
			if !mysqlCensusMatchesReplacement(consumer, replacement, len(direct.mysqlConsumers) != 0) {
				return AbsenceReceipt{}, invalidMySQLAbsenceCensus()
			}
		}
		if direct.mysqlPrior != nil && !direct.mysqlPrior.matchesMembers(consumer) {
			return AbsenceReceipt{}, invalidMySQLPresentOwnership()
		}
	}
	if managed != nil && managed.dormant != nil {
		dormant = managed.dormant
	}
	var extra []AbsenceVolume
	if managed != nil {
		extra = managed.additionalVolumes
	}
	volumes, observedVolumes, err := executor.censusVolumes(ctx, target, volumeDir, dormant, mysql, extra)
	if err != nil {
		return AbsenceReceipt{}, err
	}
	listed, err := executor.docker.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		return AbsenceReceipt{}, censusConflict("database absence census could not enumerate Docker containers", err)
	}
	observed := AbsenceReceipt{
		ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID, ServiceID: target.ServiceID,
		PriorContainerID: target.PriorContainerID, ConsumerNetworkID: target.ConsumerNetwork.ID,
		ConsumerDockerID: consumer.ID, PrivateDockerID: private.ID,
		CheckedConsumerIDs: make([]string, 0, len(consumer.Containers)), ObservedVolumeIDs: observedVolumes,
	}
	if target.Candidate != nil {
		var policy *RestartPolicy
		if managed != nil {
			policy = managed.restartPolicy
		}
		if err := executor.attestIsolatedCandidate(ctx, *target.Candidate, private, policy); err != nil {
			return AbsenceReceipt{}, err
		}
		observed.IsolatedCandidateID = target.Candidate.ContainerID
	}
	if managed != nil {
		observed.InactiveProxyID = managed.selected.Proxy.ContainerID
	}
	if dormant != nil {
		observed.DormantCandidateID = dormant.ContainerID
		if !slices.Contains(observedVolumes, dormant.Volume.ID) {
			return AbsenceReceipt{}, errs.New(
				errs.KindStateConflict,
				"dormant database candidate data volume is missing from the census",
			)
		}
	}
	var adoptionHolderID string
	if managed != nil && managed.adoptionHolder != nil {
		adoptionHolderID = managed.adoptionHolder.Target.ContainerID
		if !lowerHexID(adoptionHolderID) || adoptionHolderID == target.PriorContainerID ||
			adoptionHolderID == observed.InactiveProxyID || adoptionHolderID == observed.IsolatedCandidateID ||
			adoptionHolderID == observed.DormantCandidateID {
			return AbsenceReceipt{}, invalidManagedAdoptionHolder()
		}
	}
	alias := backingendpoint.New(target.ServiceID)
	seen := make(map[string]struct{}, len(consumer.Containers)+len(private.Containers))
	inspectRelated := func(id string) error {
		if _, present := seen[id]; present {
			return nil
		}
		if !lowerHexID(id) || id == target.PriorContainerID {
			return errs.New(
				errs.KindStateConflict,
				"database absence census found an invalid or reappeared container identity",
			)
		}
		seen[id] = struct{}{}
		if id == observed.IsolatedCandidateID || id == observed.InactiveProxyID || id == observed.DormantCandidateID ||
			id == adoptionHolderID {
			return nil
		}
		if direct != nil && id == direct.observerID {
			return executor.attestDirectCensusObserver(ctx, id, volumeDir)
		}
		if mysql != nil && id == mysql.containerID {
			return mysql.attest(ctx, executor, consumer)
		}
		if direct != nil && direct.mysqlPrior != nil && id == direct.mysqlPrior.target.ContainerID {
			return direct.mysqlPrior.attest(ctx, executor, consumer, alias)
		}
		result, err := executor.docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
		if err != nil {
			return censusConflict("database absence census could not inspect a related container", err)
		}
		entry := result.Container
		if entry.ID != id || entry.Config == nil || entry.State == nil || entry.NetworkSettings == nil ||
			relatedOwner(entry.Config.Labels, target) || usesBackingVolume(entry.Mounts, volumes, volumeDir) ||
			mysql != nil && mysql.relatedMount(entry.Mounts, volumeDir) {
			return errs.New(
				errs.KindStateConflict,
				"database absence census found a related runtime or storage reference",
			)
		}
		if _, attached := private.Containers[id]; attached || networkRelation(entry.NetworkSettings.Networks, private) {
			return errs.New(
				errs.KindStateConflict,
				"database absence census found an unexpected private upstream network occupant",
			)
		}
		if !aliasFree(entry, consumer, alias) {
			return errs.New(
				errs.KindStateConflict,
				"database consumer alias still has an owner or ambiguous attachment",
			)
		}
		if _, consumerMember := consumer.Containers[id]; consumerMember {
			if mysql != nil && !matchesMySQLReviewedConsumer(entry, consumer, direct.mysqlConsumers) {
				return invalidMySQLAbsenceCensus()
			}
			observed.CheckedConsumerIDs = append(observed.CheckedConsumerIDs, id)
		}
		return nil
	}
	for _, entry := range listed.Items {
		related := relatedOwner(entry.Labels, target) || usesBackingVolume(entry.Mounts, volumes, volumeDir) ||
			slices.ContainsFunc(entry.Names, func(name string) bool { return isEndpointAlias(name, alias) })
		if entry.NetworkSettings != nil {
			related = related || networkRelation(entry.NetworkSettings.Networks, consumer) ||
				networkRelation(entry.NetworkSettings.Networks, private)
		}
		if mysql != nil {
			related = related || entry.ID == mysql.containerID || mysql.relatedMount(entry.Mounts, volumeDir)
		}
		if direct != nil && direct.mysqlPrior != nil {
			related = related || entry.ID == direct.mysqlPrior.target.ContainerID
		}
		if related || entry.ID == target.PriorContainerID || entry.ID == observed.IsolatedCandidateID ||
			entry.ID == observed.InactiveProxyID || entry.ID == observed.DormantCandidateID {
			if err := inspectRelated(entry.ID); err != nil {
				return AbsenceReceipt{}, err
			}
		}
	}
	for id := range consumer.Containers {
		if err := inspectRelated(id); err != nil {
			return AbsenceReceipt{}, err
		}
	}
	for id := range private.Containers {
		if err := inspectRelated(id); err != nil {
			return AbsenceReceipt{}, err
		}
	}
	if managed != nil {
		if err := managed.verify(ctx, executor, target, consumer, private); err != nil {
			return AbsenceReceipt{}, err
		}
		if managed.attestCandidate != nil {
			id := observed.IsolatedCandidateID
			if dormant != nil {
				id = observed.DormantCandidateID
			}
			if err := managed.attestCandidate(ctx, id, volumeDir, observedVolumes); err != nil {
				return AbsenceReceipt{}, err
			}
		}
		if managed.adoptionHolder != nil {
			if err := executor.attestManagedAdoptionHolder(ctx, *managed.adoptionHolder, volumeDir, volumes, consumer, private); err != nil {
				return AbsenceReceipt{}, err
			}
		}
		observed.InactiveProxyEpoch = managed.transition.Before.Generation
		observed.CheckedConsumerIDs = append(observed.CheckedConsumerIDs, observed.InactiveProxyID)
	}
	if dormant != nil {
		if _, present := seen[dormant.ContainerID]; !present {
			return AbsenceReceipt{}, errs.New(
				errs.KindStateConflict,
				"dormant database candidate is missing from the census",
			)
		}
		if direct != nil {
			if err := executor.attestDirectCandidate(ctx, target, *direct, consumer, volumeDir); err != nil {
				return AbsenceReceipt{}, err
			}
			if _, present := seen[direct.observerID]; direct.observerID != "" && !present {
				return AbsenceReceipt{}, invalidDormantCandidateCensus()
			}
			if mysql != nil {
				if _, present := seen[mysql.containerID]; !present {
					return AbsenceReceipt{}, invalidMySQLAbsenceCensus()
				}
			}
			if direct.mysqlPrior != nil {
				if _, present := seen[direct.mysqlPrior.target.ContainerID]; !present ||
					!slices.Contains(observedVolumes, direct.mysqlPrior.target.DataVolumeID) {
					return AbsenceReceipt{}, invalidMySQLPresentOwnership()
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return AbsenceReceipt{}, err
	}
	slices.Sort(observed.CheckedConsumerIDs)
	if mysql != nil && len(direct.mysqlConsumers) != 0 {
		after, err := executor.censusNetwork(ctx, target, target.ConsumerNetwork, false)
		if err != nil {
			return AbsenceReceipt{}, err
		}
		if !sameMySQLConsumerMembers(consumer, after) {
			return AbsenceReceipt{}, invalidMySQLAbsenceCensus()
		}
	}
	return observed, nil
}

func validateAbsenceTarget(root string, target AbsenceTarget) (string, error) {
	if ids.Validate(ids.KindService, target.ServiceID) != nil || !validAbsenceNetwork(target.ConsumerNetwork) ||
		(target.PriorContainerID != "" && !lowerHexID(target.PriorContainerID)) {
		return "", errs.New(
			errs.KindValidationFailed,
			"database absence census requires exact scope and consumer network identity",
		)
	}
	if target.PrivateNetwork != (AbsenceNetwork{}) && (!validAbsenceNetwork(target.PrivateNetwork) ||
		target.PrivateNetwork.ID == target.ConsumerNetwork.ID || (target.PrivateNetwork.DockerID != "" && target.PrivateNetwork.DockerID == target.ConsumerNetwork.DockerID)) {
		return "", errs.New(
			errs.KindValidationFailed,
			"database absence census requires a distinct private network identity",
		)
	}
	if candidate := target.Candidate; candidate != nil {
		if candidate.ProjectID != target.ProjectID || candidate.EnvironmentID != target.EnvironmentID ||
			candidate.ContainerID == target.PriorContainerID || target.PrivateNetwork.DockerID == "" {
			return "", errs.New(
				errs.KindValidationFailed,
				"database candidate differs from the sealed absence census scope",
			)
		}
		if _, err := validateTarget(root, *candidate); err != nil {
			return "", err
		}
	}
	return environmentpath.Derive(root, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID,
	})
}

func validAbsenceNetwork(selected AbsenceNetwork) bool {
	return ids.Validate(ids.KindNetwork, selected.ID) == nil &&
		(selected.DockerID == "" || lowerHexID(selected.DockerID))
}

func (executor *Executor) censusNetwork(
	ctx context.Context,
	owner AbsenceTarget,
	selected AbsenceNetwork,
	internal bool,
) (network.Inspect, error) {
	name, err := networkname.New(selected.ID)
	if err != nil {
		return network.Inspect{}, err
	}
	byName, err := executor.docker.NetworkInspect(ctx, name, client.NetworkInspectOptions{})
	if errdefs.IsNotFound(err) {
		missing := network.Inspect{Network: network.Network{Name: name}}
		if selected.DockerID == "" {
			return missing, nil
		}
		_, byIDErr := executor.docker.NetworkInspect(ctx, selected.DockerID, client.NetworkInspectOptions{})
		if errdefs.IsNotFound(byIDErr) {
			return missing, nil
		}
		return network.Inspect{}, censusConflict(
			"sealed database network still exists with an unexpected name or cannot be inspected",
			byIDErr,
		)
	}
	if err != nil {
		return network.Inspect{}, censusConflict("database network ownership could not be inspected", err)
	}
	observed := byName.Network
	if selected.DockerID == "" || observed.ID != selected.DockerID || observed.Name != name ||
		observed.Driver != "bridge" ||
		observed.Scope != "local" ||
		(internal && !observed.Internal) ||
		!scopeResource(observed.Labels, owner, "network") {
		return network.Inspect{}, errs.New(
			errs.KindStateConflict,
			"database network differs from the sealed census identity",
		)
	}
	return observed, nil
}

func scopeResource(labels map[string]string, target AbsenceTarget, kind string) bool {
	return labels["com.groundplane.managed"] == "true" && labels["com.groundplane.kind"] == kind &&
		labels["com.groundplane.project-id"] == target.ProjectID && labels["com.groundplane.environment-id"] == target.EnvironmentID &&
		labels["com.groundplane.tenant-id"] == "" && labels["com.docker.compose.project"] == "gp-"+strings.ToLower(target.EnvironmentID)
}

func relatedOwner(labels map[string]string, target AbsenceTarget) bool {
	return labels["com.groundplane.project-id"] == target.ProjectID ||
		labels["com.groundplane.environment-id"] == target.EnvironmentID ||
		labels["com.groundplane.service-id"] == target.ServiceID ||
		labels["com.docker.compose.project"] == "gp-"+strings.ToLower(target.EnvironmentID)
}

func networkRelation(memberships map[string]*network.EndpointSettings, selected network.Inspect) bool {
	if selected.Name == "" {
		return false
	}
	for name, endpoint := range memberships {
		if name == selected.Name || selected.ID != "" && endpoint != nil && endpoint.NetworkID == selected.ID {
			return true
		}
	}
	return false
}

func isEndpointAlias(name, alias string) bool {
	return strings.EqualFold(strings.TrimSuffix(strings.TrimPrefix(name, "/"), "."), alias)
}

func aliasFree(entry container.InspectResponse, consumer network.Inspect, alias string) bool {
	if isEndpointAlias(entry.Name, alias) {
		return false
	}
	member, listed := consumer.Containers[entry.ID]
	if !listed {
		return !networkRelation(entry.NetworkSettings.Networks, consumer)
	}
	endpoint := entry.NetworkSettings.Networks[consumer.Name]
	return endpoint != nil && endpoint.NetworkID == consumer.ID && lowerHexID(member.EndpointID) &&
		endpoint.EndpointID == member.EndpointID &&
		member.IPv4Address.Addr() == endpoint.IPAddress &&
		!slices.ContainsFunc(endpoint.Aliases, func(name string) bool { return isEndpointAlias(name, alias) }) &&
		!slices.ContainsFunc(endpoint.DNSNames, func(name string) bool { return isEndpointAlias(name, alias) })
}

func censusConflict(message string, cause error) error {
	if cause == nil {
		return errs.New(errs.KindStateConflict, message)
	}
	return errs.WrapJoined(errs.KindStateConflict, errs.New(errs.KindStateConflict, message), cause)
}
