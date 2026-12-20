package backingfence

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// FenceMySQLDirectPresent rechecks the verified dormant replacement and
// exclusive owned data and network paths before fencing the exact original.
func (executor *Executor) FenceMySQLDirectPresent(ctx context.Context, input MySQLDirectFenceInput, grantedAt time.Time,
	authority MySQLFenceAuthority, verifyConfiguration func(context.Context) error,
) (_ backingchange.MySQLFencePresent, resultErr error) {
	var zero backingchange.MySQLFencePresent
	if executor == nil || executor.docker == nil || ctx == nil || verifyConfiguration == nil {
		return zero, invalidMySQLPresentOwnership()
	}
	prior, err := executionplan.OpenBackingInstancePredecessor(
		input.PriorInput,
		input.Plan,
		input.Attempt.Executor.HostID,
		executor.volumeRoot,
	)
	if err != nil {
		return zero, err
	}
	if prior.Target.Engine != MySQL {
		return zero, invalidMySQLPresentOwnership()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	target, err := executor.resolveMySQLPresentTarget(ctx, prior)
	if err != nil {
		return zero, err
	}
	census, err := openMySQLFenceCensus(executor.volumeRoot, input, target, prior.AuthorizedVolumeDirectory, time.Now())
	if err != nil {
		return zero, err
	}
	_, data, err := executor.InspectMySQLOriginal(ctx, prior)
	if err != nil {
		return zero, err
	}
	storage, err := mysqlrestorecandidate.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := storage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	verifyDormant := func(ctx context.Context) error {
		if err := verifyConfiguration(ctx); err != nil {
			return err
		}
		return storage.VerifyCensusDormantStorage(ctx, input.Origin, input.Adopted, census.binding)
	}
	return executor.FenceMySQLOriginal(ctx, MySQLOriginalFence{
		Prior: prior, GrantRevision: input.GrantRevision, GrantedAt: grantedAt,
	}, authority, func(ctx context.Context) error {
		return executor.verifyMySQLPresentOwnership(ctx, census, prior, data, verifyDormant)
	})
}

func (executor *Executor) resolveMySQLPresentTarget(
	ctx context.Context,
	prior backingchange.DirectPredecessor,
) (AbsenceTarget, error) {
	name, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil {
		return AbsenceTarget{}, err
	}
	target := AbsenceTarget{
		ProjectID:       prior.Target.ProjectID,
		EnvironmentID:   prior.Target.EnvironmentID,
		ServiceID:       prior.Target.ServiceID,
		ConsumerNetwork: AbsenceNetwork{ID: prior.ConsumerNetworkID},
		RetainedVolumes: []AbsenceVolume{{ID: prior.Target.DataVolumeID, Key: prior.Target.DataVolumeKey}},
	}
	result, err := executor.docker.NetworkInspect(ctx, name, client.NetworkInspectOptions{})
	if err != nil {
		return AbsenceTarget{}, censusConflict("reviewed MySQL consumer network could not be inspected", err)
	}
	observed := result.Network
	if !lowerHexID(observed.ID) || observed.Name != name || observed.Driver != "bridge" || observed.Scope != "local" ||
		!scopeResource(observed.Labels, target, "network") {
		return AbsenceTarget{}, invalidMySQLPresentOwnership()
	}
	target.ConsumerNetwork.DockerID = observed.ID
	return target, nil
}

func (executor *Executor) verifyMySQLPresentOwnership(
	ctx context.Context,
	census mySQLFenceCensus,
	prior backingchange.DirectPredecessor,
	expected backingchange.MySQLFenceStorage,
	verifyDormant func(context.Context) error,
) error {
	ctx, cancel := context.WithTimeout(ctx, absenceLimit)
	defer cancel()
	if err := verifyDormant(ctx); err != nil {
		return err
	}
	state, stored, err := executor.InspectMySQLOriginal(ctx, prior)
	if err != nil {
		return err
	}
	if stored != expected {
		return invalidMySQLPresentOwnership()
	}
	original := mysqlPresentOriginal{
		target:            prior.Target,
		observed:          state,
		reviewedConsumers: len(census.direct.mysqlConsumers) != 0,
	}
	census.direct.mysqlPrior = &original
	proof, err := executor.proveAbsence(ctx, census.target, nil, &census.direct)
	if err != nil {
		return err
	}
	if err := verifyDormant(ctx); err != nil {
		return err
	}
	state, stored, err = executor.InspectMySQLOriginal(ctx, prior)
	if err != nil {
		return err
	}
	consumer, err := executor.censusNetwork(ctx, census.target, census.target.ConsumerNetwork, false)
	if err != nil {
		return err
	}
	var active string
	if state.Status == Running {
		active = state.ContainerID
	}
	if state != original.observed || stored != expected || !original.matchesMembers(consumer) ||
		!mysqlCheckedConsumerMembers(consumer, active, proof.CheckedConsumerIDs) {
		return invalidMySQLPresentOwnership()
	}
	return original.attest(ctx, executor, consumer, backingendpoint.New(prior.Target.ServiceID))
}

type mysqlPresentOriginal struct {
	target            Target
	observed          Observation
	replacement       string
	reviewedConsumers bool
}

func (original mysqlPresentOriginal) matchesMembers(consumer network.Inspect) bool {
	if consumer.ID == "" {
		return false
	}
	if original.observed.Status == Exited {
		if !original.observed.RestartDisabled || original.observed.ExitCode != 0 {
			return false
		}
		return mysqlCensusMatchesReplacement(consumer, original.replacement, original.reviewedConsumers)
	}
	if original.observed.Status != Running || original.replacement != "" ||
		!mysqlCensusMatchesReplacement(consumer, original.target.ContainerID, original.reviewedConsumers) {
		return false
	}
	member, present := consumer.Containers[original.target.ContainerID]
	address := member.IPv4Address.Addr()
	return present && lowerHexID(member.EndpointID) && address.Is4() && address.IsGlobalUnicast()
}

func mysqlCensusMatchesReplacement(consumer network.Inspect, replacement string, reviewedConsumers bool) bool {
	if consumer.ID == "" {
		return false
	}
	if replacement == "" {
		return reviewedConsumers || len(consumer.Containers) == 0
	}
	_, present := consumer.Containers[replacement]
	return present && (reviewedConsumers || len(consumer.Containers) == 1)
}

func (original mysqlPresentOriginal) attest(
	ctx context.Context,
	executor *Executor,
	consumer network.Inspect,
	alias string,
) error {
	result, err := executor.docker.ContainerInspect(ctx, original.target.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return censusConflict("reviewed MySQL original could not be inspected in the ownership census", err)
	}
	entry := result.Container
	if entry.ID != original.target.ContainerID || entry.Image != original.target.ImageID ||
		entry.Config == nil || entry.HostConfig == nil || entry.State == nil || entry.NetworkSettings == nil ||
		entry.HostConfig.Privileged || entry.HostConfig.AutoRemove || entry.State.OOMKilled || entry.State.Error != "" ||
		!sameRuntimeLabels(
			entry.Config.Labels,
			original.target,
		) || !original.matchesMembers(consumer) || len(entry.Mounts) != 1 {
		return invalidMySQLPresentOwnership()
	}
	data := entry.Mounts[0]
	if data.Type != mount.TypeVolume || data.Name != "gp_vol_"+strings.ToLower(original.target.DataVolumeID) ||
		data.Destination != MySQL.DataPath() || !data.RW {
		return invalidMySQLPresentOwnership()
	}
	for _, ports := range entry.NetworkSettings.Ports {
		if len(ports) != 0 {
			return invalidMySQLPresentOwnership()
		}
	}
	state, err := inspectState(original.target, entry.State, entry.HostConfig.RestartPolicy)
	if err != nil {
		return err
	}
	if state != original.observed {
		return invalidMySQLPresentOwnership()
	}
	if state.Status == Exited {
		if !inactiveDormantCandidateNetwork(entry, consumer) {
			return invalidMySQLPresentOwnership()
		}
		return nil
	}
	member := consumer.Containers[entry.ID]
	endpoint := entry.NetworkSettings.Networks[consumer.Name]
	if string(entry.HostConfig.NetworkMode) != consumer.Name || entry.HostConfig.PublishAllPorts ||
		len(entry.HostConfig.PortBindings) != 0 ||
		len(entry.NetworkSettings.Networks) != 1 ||
		endpoint == nil ||
		endpoint.NetworkID != consumer.ID ||
		endpoint.EndpointID != member.EndpointID ||
		endpoint.IPAddress != member.IPv4Address.Addr() ||
		(!slices.Contains(endpoint.Aliases, alias) && !slices.Contains(endpoint.DNSNames, alias)) {
		return invalidMySQLPresentOwnership()
	}
	return nil
}

func invalidMySQLPresentOwnership() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL fencing requires the exact original and dormant replacement with exclusive storage and consumer network ownership",
	)
}
