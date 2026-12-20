package backingfence

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/moby/moby/client"
)

func mySQLStartDataMatches(input MySQLDirectFenceInput, checked executionplan.MySQLFinalDataObservation) bool {
	adopted := input.Adopted
	return checked.Candidate == input.Dormant && checked.Candidate.DataDockerName == adopted.DockerVolume &&
		checked.Storage.Device == adopted.Intent.Device && checked.Storage.Inode == adopted.Intent.Inode &&
		checked.Storage.ServerUUID == adopted.ServerUUID && checked.TreeSHA256 == adopted.TreeSHA256 &&
		checked.Bytes == adopted.Bytes && checked.Entries == adopted.Entries &&
		hex.EncodeToString(checked.CatalogSHA256[:]) == input.Origin.ExpectedCatalogInventorySHA256
}

func (executor *Executor) readMySQLStartedCandidate(
	ctx context.Context,
	input MySQLFinalDataInput,
	fence executionplan.MySQLFenceObservation,
	census mySQLFenceCensus,
	prior *backingchange.DirectPredecessor,
	runtime mysqlRunningCandidateExpectation,
	verifyStorage func(context.Context) error,
) (MySQLStartedCandidate, error) {
	var zero MySQLStartedCandidate
	ctx, cancel := context.WithTimeout(ctx, absenceLimit)
	defer cancel()
	check := func(ctx context.Context) error {
		if err := verifyStorage(ctx); err != nil {
			return err
		}
		if prior != nil {
			return executor.verifyMySQLFinalDataOriginal(ctx, *prior, *fence.Present, input.FenceGrantedAt)
		}
		return nil
	}
	if err := check(ctx); err != nil {
		return zero, err
	}
	running, err := executor.inspectMySQLStartedCandidate(ctx, census, runtime)
	if err != nil {
		return zero, err
	}
	census.direct.started = &running
	if prior != nil {
		stopped := Observation{ContainerID: fence.Present.ContainerID, StartedAt: fence.Present.StartedAt,
			FinishedAt: fence.Present.FinishedAt, Status: Exited, RestartDisabled: true}
		census.direct.mysqlPrior = &mysqlPresentOriginal{
			target:            prior.Target,
			observed:          stopped,
			replacement:       running.ContainerID,
			reviewedConsumers: len(census.direct.mysqlConsumers) != 0,
		}
	}
	if _, err := executor.proveAbsence(ctx, census.target, nil, &census.direct); err != nil {
		return zero, err
	}
	if err := check(ctx); err != nil {
		return zero, err
	}
	confirmed, err := executor.inspectMySQLStartedCandidate(ctx, census, runtime)
	if err != nil {
		return zero, err
	}
	if confirmed != running {
		return zero, invalidMySQLCandidateStart()
	}
	if prior == nil && census.target.PriorContainerID != "" {
		if err := executor.requireMySQLOriginalAbsent(ctx, census.target.PriorContainerID); err != nil {
			return zero, err
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return MySQLStartedCandidate{
		Prepared:   runtime.prepared,
		StartedAt:  running.StartedAt,
		Network:    census.binding.ConsumerNetwork,
		EndpointID: running.EndpointID,
		Address:    running.Address.String(),
	}, nil
}

type mysqlRunningCandidateExpectation struct {
	prepared  executionplan.MySQLFinalDataObservation
	notBefore time.Time
	deadline  time.Time
}

func (executor *Executor) inspectMySQLStartedCandidate(
	ctx context.Context,
	census mySQLFenceCensus,
	runtime mysqlRunningCandidateExpectation,
) (
	DirectStartedCandidate, error,
) {
	var zero DirectStartedCandidate
	consumer, err := executor.censusNetwork(ctx, census.target, census.target.ConsumerNetwork, false)
	if err != nil {
		return zero, err
	}
	member, present := consumer.Containers[census.direct.ContainerID]
	address := member.IPv4Address.Addr()
	if consumer.ID == "" || consumer.ID != runtime.prepared.ConsumerDockerID || !present ||
		len(census.direct.mysqlConsumers) == 0 && len(consumer.Containers) != 1 ||
		!lowerHexID(member.EndpointID) || !address.Is4() || !address.IsGlobalUnicast() {
		return zero, invalidMySQLCandidateStart()
	}
	result, err := executor.docker.ContainerInspect(ctx, census.direct.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return zero, censusConflict("started MySQL candidate cannot be inspected", err)
	}
	entry := result.Container
	if entry.ID != census.direct.ContainerID || entry.Image != census.direct.ImageID || entry.State == nil ||
		entry.HostConfig == nil ||
		entry.Config == nil ||
		entry.HostConfig.Privileged ||
		entry.HostConfig.AutoRemove {
		return zero, invalidMySQLCandidateStart()
	}
	startedAt, err := time.Parse(time.RFC3339Nano, entry.State.StartedAt)
	if err != nil || startedAt.Before(runtime.notBefore) || !startedAt.Before(runtime.deadline) ||
		startedAt.After(time.Now()) {
		return zero, invalidMySQLCandidateStart()
	}
	running := DirectStartedCandidate{DormantCandidate: census.direct.DormantCandidate, StartedAt: startedAt.UTC(),
		NetworkID: consumer.ID, EndpointID: member.EndpointID, Address: address}
	started := census.direct
	started.started = &running
	volumeDir, err := validateAbsenceTarget(executor.volumeRoot, census.target)
	if err != nil {
		return zero, err
	}
	if err := executor.attestDirectCandidate(ctx, census.target, started, consumer, volumeDir); err != nil {
		return zero, err
	}
	return running, nil
}
