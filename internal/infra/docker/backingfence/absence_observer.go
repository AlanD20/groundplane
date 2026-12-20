package backingfence

import (
	"context"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

const PostgresRestoreLifecycleObserverCommand = "postgres-restore-lifecycle-helper"
const PostgresRestoreLifecycleObserverRole = "postgres-restore-runtime-executor"

// DirectCensusObserver is the exact current pinned helper container. Its own
// read-only Environment mount is accounted for independently by the census.
type DirectCensusObserver struct{ id string }

func (executor *Executor) OpenDirectCensusObserver(ctx context.Context, hostname string) (DirectCensusObserver, error) {
	if decoded, err := hex.DecodeString(hostname); len(hostname) != 12 || err != nil ||
		hex.EncodeToString(decoded) != hostname {
		return DirectCensusObserver{}, invalidDormantCandidateCensus()
	}
	result, err := executor.docker.ContainerInspect(ctx, hostname, client.ContainerInspectOptions{})
	if err != nil {
		return DirectCensusObserver{}, censusConflict("database restore helper identity could not be inspected", err)
	}
	container := result.Container
	if !lowerHexID(container.ID) || !strings.HasPrefix(container.ID, hostname) || container.Config == nil ||
		container.Config.Hostname != hostname {
		return DirectCensusObserver{}, invalidDormantCandidateCensus()
	}
	return DirectCensusObserver{id: container.ID}, nil
}

func (executor *Executor) ProveDirectAbsenceFromObserver(
	ctx context.Context,
	target AbsenceTarget,
	dormant DormantCandidate,
	observer DirectCensusObserver,
) (AbsenceReceipt, error) {
	if !validDirectCensusCandidate(target, dormant) || !validDirectCensusObserver(observer, target, dormant) {
		return AbsenceReceipt{}, invalidDormantCandidateCensus()
	}
	return executor.proveAbsence(
		ctx,
		target,
		nil,
		&directCensusCandidate{DormantCandidate: dormant, observerID: observer.id},
	)
}

// ProveDirectOnlyCandidateFromObserver repeats the missing-primary census
// after start. The exact candidate endpoint is the only allowed writer.
func (executor *Executor) ProveDirectOnlyCandidateFromObserver(
	ctx context.Context,
	target AbsenceTarget,
	candidate DirectStartedCandidate,
	observer DirectCensusObserver,
) (AbsenceReceipt, error) {
	if !validDirectCensusObserver(observer, target, candidate.DormantCandidate) {
		return AbsenceReceipt{}, invalidDormantCandidateCensus()
	}
	return executor.proveDirectOnlyCandidate(ctx, target, candidate, observer.id)
}

func validDirectCensusObserver(observer DirectCensusObserver, target AbsenceTarget, candidate DormantCandidate) bool {
	return lowerHexID(observer.id) && observer.id != candidate.ContainerID && observer.id != target.PriorContainerID
}

func (executor *Executor) attestDirectCensusObserver(ctx context.Context, id, volumeDir string) error {
	result, err := executor.docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		return censusConflict("current restore helper could not be inspected", err)
	}
	entry := result.Container
	if entry.ID != id || entry.Config == nil || entry.HostConfig == nil || entry.State == nil || !entry.State.Running ||
		entry.Config.Hostname != id[:12] || !imageref.IsDigestPinned(entry.Config.Image) ||
		!slices.Equal([]string(entry.Config.Cmd), []string{PostgresRestoreLifecycleObserverCommand}) ||
		entry.Config.Labels["io.groundplane.role"] != PostgresRestoreLifecycleObserverRole ||
		entry.HostConfig.Privileged || !entry.HostConfig.ReadonlyRootfs || entry.HostConfig.NetworkMode != "none" ||
		entry.HostConfig.PublishAllPorts || len(entry.HostConfig.PortBindings) != 0 || !slices.Equal(entry.HostConfig.CapDrop, []string{"ALL"}) ||
		len(entry.HostConfig.CapAdd) != 0 || (len(entry.Mounts) != 2 && len(entry.Mounts) != 3) {
		return invalidDormantCandidateCensus()
	}
	var environment, socket bool
	for _, item := range entry.Mounts {
		if item.Type == mount.TypeTmpfs && item.Destination == "/run/groundplane/compose" && item.Source == "" {
			continue
		}
		if item.Type != mount.TypeBind || item.Source != item.Destination {
			return invalidDormantCandidateCensus()
		}
		environment = environment || item.Source == volumeDir && !item.RW
		socket = socket || item.Source == "/var/run/docker.sock"
	}
	if !environment || !socket {
		return invalidDormantCandidateCensus()
	}
	return nil
}
