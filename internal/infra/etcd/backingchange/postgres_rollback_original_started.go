package backingchange

import (
	"context"
	"net/netip"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresRollbackOriginalStartedKind = "backing-change-postgres-rollback-original-started"

// PostgresRollbackStartedRuntime is the authenticated Agent's exact readback.
// The Agent verifies actual Docker configuration against the sealed artifact.
type PostgresRollbackStartedRuntime struct {
	ContainerID    string                         `json:"container_id"`
	LocalImageID   string                         `json:"local_image_id"`
	ArtifactSHA256 string                         `json:"artifact_sha256"`
	Storage        change.PostgresStorageIdentity `json:"storage"`
	StartedAt      time.Time                      `json:"started_at"`
	NetworkID      string                         `json:"network_id"`
	EndpointID     string                         `json:"endpoint_id"`
	Address        string                         `json:"address"`
}

type PostgresRollbackOriginalStartedRequest struct {
	GrantRevision int64                          `json:"grant_revision"`
	Original      PostgresRollbackStartedRuntime `json:"original"`
	Candidate     PostgresFencePresent           `json:"candidate"`
	ObservedAt    time.Time                      `json:"observed_at"`
}

type storedPostgresRollbackOriginalStarted struct {
	Attempt    AttemptRef                             `json:"attempt"`
	Request    PostgresRollbackOriginalStartedRequest `json:"request"`
	RecordedAt time.Time                              `json:"recorded_at"`
}

func postgresRollbackOriginalStartedKey(workID string) string {
	return postgresRollbackStateKey(workID) + "/original-started"
}

// PrepareDirectPostgresRollbackOriginalStarted accounts for the native
// EnableOriginal grant after exact readback. This receipt authorizes no Docker
// operation. A replay returns the original evidence without a second write.
func (repository *Repository) PrepareDirectPostgresRollbackOriginalStarted(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request PostgresRollbackOriginalStartedRequest,
	at time.Time,
) (PreparedPostgresRollbackFenceReceipt, error) {
	var zero PreparedPostgresRollbackFenceReceipt
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	if loaded.enable == nil || loaded.receipt == nil || view.Work.Item.Item.Phase != workexecution.Running ||
		view.Attempt.Attempt.StartedAt == nil || !backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, conflict("PostgreSQL rollback original start readback requires the committed enable grant")
	}
	actions, err := repository.readPostgresRollbackFenceActions(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if actions.DisabledRevision != loaded.receipt.DisabledRevision ||
		actions.ShutdownRevision != loaded.receipt.ShutdownRevision {
		return zero, conflict(
			"PostgreSQL rollback original start readback requires the exact predecessor fence actions",
		)
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, view)
	if err != nil {
		return zero, err
	}
	return preparePostgresRollbackOriginalStartedReceipt(
		loaded,
		ref,
		request,
		at,
		append(append(loaded.guards, actions.Conditions...), claims...),
	)
}

func validatePostgresRollbackOriginalStarted(
	request PostgresRollbackOriginalStartedRequest,
	source PostgresRollbackSource,
	grant storedPostgresRollbackEnableOriginal,
	grantRevision int64,
	deadline, at time.Time,
) error {
	started, stopped := request.Original, grant.Request.Observation
	endpoint := source.Serving.Candidate
	address, err := netip.ParseAddr(started.Address)
	if request.GrantRevision <= 0 || request.GrantRevision != grantRevision ||
		request.Candidate != stopped.Candidate || request.Candidate.Status != "exited" ||
		!request.Candidate.RestartDisabled || request.Candidate.ExitCode != 0 ||
		!request.Candidate.Storage.Valid() || request.Candidate.Storage == started.Storage ||
		started.ContainerID != stopped.Original.ContainerID || started.ContainerID == request.Candidate.ContainerID ||
		started.ContainerID != source.OriginalRuntime.Target.ContainerID ||
		started.LocalImageID != stopped.OriginalImageID || started.LocalImageID != source.OriginalRuntime.Target.ImageID ||
		!workloadimage.LocalIDValid(started.LocalImageID) || started.ArtifactSHA256 != stopped.OriginalArtifactSHA256 ||
		started.ArtifactSHA256 != source.OriginalRuntime.AppliedArtifactSHA256 || !recordcodec.ValidNonZeroSHA256(started.ArtifactSHA256) ||
		!started.Storage.Valid() || started.Storage != stopped.Original.Storage || started.Storage != source.OriginalFence.Storage ||
		started.NetworkID != endpoint.NetworkID || !recordcodec.ValidNonZeroSHA256(started.NetworkID) ||
		!recordcodec.ValidNonZeroSHA256(started.EndpointID) || started.EndpointID == endpoint.EndpointID ||
		err != nil || !address.IsGlobalUnicast() || address.Is4In6() || address.Zone() != "" || address.String() != started.Address ||
		!backupruntime.ValidBackupRuntimeInstant(started.StartedAt) || !started.StartedAt.After(grant.RecordedAt) ||
		!started.StartedAt.After(
			stopped.Original.FinishedAt,
		) || !backupruntime.ValidBackupRuntimeInstant(request.ObservedAt) ||
		request.ObservedAt.Before(started.StartedAt) || !request.ObservedAt.Before(deadline) ||
		!backupruntime.ValidBackupRuntimeInstant(
			at,
		) || request.ObservedAt.After(at) || at.Sub(request.ObservedAt) > postgresRollbackPreflightAge {
		return conflict(
			"PostgreSQL rollback original start requires its exact retained runtime, new endpoint, and continuously fenced candidate",
		)
	}
	return nil
}

func preparePostgresRollbackOriginalStartedReceipt(loaded postgresRollbackSnapshot, ref AttemptRef,
	request PostgresRollbackOriginalStartedRequest, at time.Time, guards []keyvalue.Condition,
) (PreparedPostgresRollbackFenceReceipt, error) {
	var zero PreparedPostgresRollbackFenceReceipt
	if saved := loaded.enabled; saved != nil {
		if saved.Request != request || at.Before(saved.RecordedAt) {
			return zero, conflict("PostgreSQL rollback original start was already verified with different evidence")
		}
		return PreparedPostgresRollbackFenceReceipt{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: loaded.enabledRevision},
			Receipt:    loaded.state.Progress.Receipts[2],
			RecordedAt: saved.RecordedAt,
		}, nil
	}
	attempt, task := loaded.view.Attempt.Attempt, loaded.view.Work.Task.Task
	if err := validatePostgresRollbackOriginalStarted(request, loaded.source, *loaded.enable, loaded.enableRevision, attempt.Deadline, at); err != nil {
		return zero, err
	}
	if !at.Before(attempt.Deadline) || !at.Before(task.Deadline) {
		return zero, conflict("PostgreSQL rollback original start readback expired before settlement")
	}
	receipt := storedPostgresRollbackOriginalStarted{Attempt: ref, Request: request, RecordedAt: at}
	event, err := encode(postgresRollbackOriginalStartedKind, receipt)
	if err != nil {
		return zero, err
	}
	defer clear(event)
	return preparePostgresRollbackCheckpoint(
		loaded,
		ref,
		loaded.enable.Effect,
		at,
		5,
		postgresRollbackOriginalStartedKey(ref.WorkID),
		event,
		guards,
	)
}

func openPostgresRollbackOriginalStarted(
	ref AttemptRef,
	view workqueue.ResumeView,
	state storedPostgresRollback,
	source PostgresRollbackSource,
	grant *storedPostgresRollbackEnableOriginal,
	grantRevision int64,
	value *keyvalue.KeyValue,
	stateRevision, revision int64,
) (*storedPostgresRollbackOriginalStarted, int64, error) {
	if len(state.Progress.Receipts) < 3 && value == nil {
		return nil, 0, nil
	}
	latest := len(state.Progress.Receipts) == 3 && state.Progress.Pending == nil
	if len(state.Progress.Receipts) < 3 || grant == nil || value == nil || value.Version != 1 ||
		value.ModRevision > stateRevision || grantRevision >= value.ModRevision || latest != (value.ModRevision == stateRevision) {
		return nil, 0, conflict("PostgreSQL rollback original start readback differs from its stored progress")
	}
	key := postgresRollbackOriginalStartedKey(ref.WorkID)
	saved, err := decode[storedPostgresRollbackOriginalStarted](
		postgresRollbackOriginalStartedKind,
		value,
		key,
		revision,
	)
	if err != nil || saved.Attempt != ref ||
		validatePostgresRollbackOriginalStarted(
			saved.Request,
			source,
			*grant,
			grantRevision,
			view.Attempt.Attempt.Deadline,
			saved.RecordedAt,
		) != nil {
		return nil, 0, conflict(
			"PostgreSQL rollback original start readback has no exact grant or retained endpoint authority",
		)
	}
	receipt, checkpoint := state.Progress.Receipts[2], view.Checkpoint
	if receipt.Effect != grant.Effect || receipt.Proof != evidence(value.Value, state.Progress.Plan) {
		return nil, 0, conflict("PostgreSQL rollback original start readback differs from its stored receipt")
	}
	if latest &&
		(checkpoint.Record == nil || checkpoint.Revision != stateRevision || checkpoint.Record.AttemptID != ref.AttemptID ||
			checkpoint.Record.Sequence != 5 || checkpoint.Record.Evidence != receipt.Proof ||
			checkpoint.Record.StageID != postgresRollbackStageID(view.Work.Task.Task, change.EnableOriginal) ||
			!checkpoint.Record.RecordedAt.Equal(saved.RecordedAt)) {
		return nil, 0, conflict("PostgreSQL rollback original start readback differs from its co-committed checkpoint")
	}
	return &saved, value.ModRevision, nil
}
