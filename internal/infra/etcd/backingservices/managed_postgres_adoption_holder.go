package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// Reopen the terminal publication's immutable fence records at the current
// fixed read revision. The active adoption reservation has been deleted and
// the original MVCC revision may already be compacted.
func (repository *Repository) readManagedPostgresAdoptionHolder(ctx context.Context,
	publication managedPostgresAdoptionPublication, readRevision int64,
) (backingchange.ManagedPostgresAdoptionHolder, []keyvalue.Condition, error) {
	var zero backingchange.ManagedPostgresAdoptionHolder
	attempt, proof := publication.Terminal, publication.Proof
	keys := managedAdoptionFenceKeys(attempt.WorkItemID)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, readRevision, keys[:]...)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, 0, len(keys))
	previousRevision := proof.Topology.OwnerHeadRevision
	for index, row := range rows {
		if row == nil || row.Version != 1 || row.ModRevision <= previousRevision {
			return zero, nil, invalidManagedPostgresAdoptionFence()
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index], ModRevision: row.ModRevision})
		previousRevision = row.ModRevision
	}
	disableRow, shutdownRow, stopRow := rows[0], rows[1], rows[2]
	if stopRow.ModRevision != proof.FenceRevision ||
		managedAdoptionFenceEvidence(attempt.Input, stopRow.Value) != proof.FenceEvidence {
		return zero, nil, invalidManagedPostgresAdoptionFence()
	}
	disable, disableErr := recordcodec.Decode[storedManagedAdoptionFenceAction](
		disableRow.Value,
		managedAdoptionFenceActionKind,
	)
	shutdown, shutdownErr := recordcodec.Decode[storedManagedAdoptionFenceAction](
		shutdownRow.Value,
		managedAdoptionFenceActionKind,
	)
	stop, stopErr := recordcodec.Decode[storedManagedAdoptionFenceReceipt](
		stopRow.Value,
		managedAdoptionFenceReceiptKind,
	)
	if disableErr != nil || shutdownErr != nil || stopErr != nil {
		return zero, nil, invalidManagedPostgresAdoptionFence()
	}
	target, report := disable.Action.Target, stop.Report
	holder := backingchange.ManagedPostgresAdoptionHolder{
		Target:        target,
		Storage:       report.Storage,
		FinishedAt:    report.FinishedAt,
		FenceRevision: proof.FenceRevision,
		FenceEvidence: proof.FenceEvidence,
	}
	if !holder.MatchesPrimary(proof.Topology) || report.DisableRevision != disableRow.ModRevision ||
		report.ShutdownRevision != shutdownRow.ModRevision || !matchesTerminalManagedAdoptionFence(publication, disable, shutdown, stop) {
		return zero, nil, invalidManagedPostgresAdoptionFence()
	}
	return holder, guards, nil
}

func matchesTerminalManagedAdoptionFence(publication managedPostgresAdoptionPublication,
	disable, shutdown storedManagedAdoptionFenceAction, stop storedManagedAdoptionFenceReceipt,
) bool {
	attempt, topology := publication.Terminal, publication.Proof.Topology
	report, target := stop.Report, disable.Action.Target
	if attempt.StartedAt == nil || attempt.FinishedAt == nil || disable.Executor != attempt.Executor ||
		shutdown.Executor != attempt.Executor || stop.Executor != attempt.Executor ||
		disable.Action.Action != executionplan.ManagedPostgresAdoptionDisableRestart || disable.Action.PreviousRevision != 0 {
		return false
	}
	wantShutdown := disable.Action
	wantShutdown.Action = executionplan.ManagedPostgresAdoptionRequestShutdown
	wantShutdown.PreviousRevision = report.DisableRevision
	return shutdown.Action == wantShutdown && report.AttemptID == attempt.ID &&
		report.AttemptID == disable.Action.AttemptID &&
		report.WorkInput == attempt.Input &&
		report.WorkInput == disable.Action.WorkInput &&
		report.Approved.Validate() == nil &&
		report.Approved == disable.Action.Approved &&
		target.ServiceID == topology.ServiceID &&
		target.ImageID == topology.Primary.ImageID &&
		report.ContainerID == target.ContainerID &&
		report.StartedAt.Equal(target.StartedAt) &&
		report.VolumeID == target.DataVolumeID &&
		report.VolumeKey == target.DataVolumeKey &&
		report.Storage == disable.Action.Storage &&
		report.ConsumerDockerID == topology.ConsumerNetwork.DockerID &&
		report.ConsumerDockerID == disable.Action.ConsumerDockerID &&
		recordcodec.ValidSHA256(report.EndpointID) &&
		report.EndpointID == disable.Action.EndpointID &&
		report.EndpointID != topology.ConsumerEndpointID &&
		report.EndpointID != report.ConsumerDockerID &&
		report.Exited &&
		report.RestartDisabled &&
		report.ExitCode == 0 &&
		report.AliasVacant &&
		recordcodec.IsCanonicalUTC(disable.AdmittedAt) &&
		recordcodec.IsCanonicalUTC(disable.ExpiresAt) &&
		recordcodec.IsCanonicalUTC(shutdown.AdmittedAt) &&
		recordcodec.IsCanonicalUTC(shutdown.ExpiresAt) &&
		recordcodec.IsCanonicalUTC(report.ObservedAt) &&
		recordcodec.IsCanonicalUTC(stop.RecordedAt) &&
		!disable.AdmittedAt.Before(*attempt.StartedAt) &&
		disable.AdmittedAt.Before(disable.ExpiresAt) &&
		!shutdown.AdmittedAt.Before(disable.AdmittedAt) &&
		!report.FinishedAt.Before(shutdown.AdmittedAt) &&
		report.FinishedAt.Before(shutdown.ExpiresAt) &&
		!report.ObservedAt.Before(report.FinishedAt) &&
		report.ObservedAt.Before(attempt.Deadline) &&
		!stop.RecordedAt.Before(report.ObservedAt) &&
		stop.RecordedAt.Sub(report.ObservedAt) <= 30*time.Second &&
		!stop.RecordedAt.After(*attempt.FinishedAt)
}
