package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RestoreCandidateRequest contains only the isolated replacement stage and
// its pinned image. It cannot name a serving container, volume or network.
type RestoreCandidateRequest struct {
	Stage                 Stage
	PointID               string
	ImageReference        string
	ImageID               string
	ExpectedCatalogSHA256 [sha256.Size]byte
	Timeout               time.Duration
}

type RestoreCandidateLaunch struct {
	PointID         string
	ContainerID     string
	StageVolumeName string
}

// RestoreCandidateRecorder returns success only after the unstarted
// candidate's exact launch record is durable.
type RestoreCandidateRecorder func(context.Context, RestoreCandidateLaunch) error

// RestoreCandidateStorage identifies underlying storage for a later explicit
// ownership transfer. Temporary stage retirement still owns it until then.
type RestoreCandidateStorage struct {
	Stage         Stage
	DockerVolume  string
	PayloadDevice uint64
	PayloadInode  uint64
	DataDirectory string
	DataDevice    uint64
	DataInode     uint64
}

type RestoreCandidateEvidence struct {
	ContainerID   string
	ImageID       string
	StartedAt     time.Time
	ServerVersion string
	CatalogSHA256 [sha256.Size]byte
	Storage       RestoreCandidateStorage
}

// PrepareRestoreCandidate verifies the plain base backup offline, then boots
// its private disposable copy. The running image uses generated local-only
// configuration and has no access to the original database's storage.
func (executor *Executor) PrepareRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	record RestoreCandidateRecorder,
) (RestoreCandidateEvidence, error) {
	if err := validateRestoreCandidate(request); err != nil {
		return RestoreCandidateEvidence{}, err
	}
	if record == nil {
		return RestoreCandidateEvidence{}, errs.New(
			errs.KindValidationFailed,
			"postgres restore candidate requires a durable launch recorder",
		)
	}
	ctx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	if err := executor.verify(ctx, request.Stage); err != nil {
		return RestoreCandidateEvidence{}, err
	}
	containerID, err := executor.createRestoreCandidate(ctx, request)
	if err != nil {
		return RestoreCandidateEvidence{}, err
	}
	launch := RestoreCandidateLaunch{
		PointID:         request.PointID,
		ContainerID:     containerID,
		StageVolumeName: request.Stage.VolumeName(),
	}
	if err := executor.requireUnstartedRestoreCandidate(ctx, request, launch); err != nil {
		return RestoreCandidateEvidence{}, err
	}
	if err := record(ctx, launch); err != nil {
		// The caller may have committed the launch and lost its acknowledgement.
		return RestoreCandidateEvidence{}, err
	}
	if err := executor.requireUnstartedRestoreCandidate(ctx, request, launch); err != nil {
		return RestoreCandidateEvidence{}, err
	}
	if _, err := executor.docker(ctx, inspectionTime, "start", "container", "start", launch.ContainerID); err != nil {
		return RestoreCandidateEvidence{}, err
	}
	return executor.verifyRestoreCandidate(ctx, request, launch)
}

// ResumeRestoreCandidate verifies only the original durable candidate. It
// never repeats offline verification on already recovered files or starts a
// created-only candidate without a proven atomic Docker launch condition.
func (executor *Executor) ResumeRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
) (RestoreCandidateEvidence, error) {
	if err := validateRestoreLaunch(request, launch); err != nil {
		return RestoreCandidateEvidence{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	return executor.verifyRestoreCandidate(ctx, request, launch)
}

// RetireRestoreCandidate stops a caller-classified isolated candidate and
// removes its exact container. The separately owned stage remains available
// to cleanup or to a promotion plan that verifies its shutdown and storage.
func (executor *Executor) RetireRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
) error {
	if err := validateRestoreLaunch(request, launch); err != nil {
		return err
	}
	absent, err := executor.writerAbsent(ctx, launch.ContainerID)
	if err != nil || absent {
		return err
	}
	observed, err := executor.observeRestoreCandidate(ctx, request, launch)
	if err != nil {
		return err
	}
	if observed.State.Running {
		if _, err := executor.docker(ctx, cleanupTime, "stop", "container", "stop", "--time=15", launch.ContainerID); err != nil {
			return err
		}
		observed, err = executor.observeRestoreCandidate(ctx, request, launch)
		if err != nil {
			return err
		}
	}
	if observed.State.Running || observed.State.Status != "created" && observed.State.Status != "exited" {
		return errs.New(errs.KindStateConflict, "postgres restore candidate is not confirmed stopped")
	}
	return executor.removeWriter(ctx, launch.ContainerID)
}

// RetireUnacknowledgedRestoreCandidate removes an exact created-only candidate
// after its former executor is fenced and the caller proves no recorded launch.
func (executor *Executor) RetireUnacknowledgedRestoreCandidate(
	ctx context.Context,
	request RestoreCandidateRequest,
) error {
	if err := validateRestoreCandidate(request); err != nil {
		return err
	}
	id, err := executor.findContainer(ctx, restoreCandidateName(request))
	if err != nil || id == "" {
		return err
	}
	launch := RestoreCandidateLaunch{
		PointID:         request.PointID,
		ContainerID:     id,
		StageVolumeName: request.Stage.VolumeName(),
	}
	if err := executor.requireUnstartedRestoreCandidate(ctx, request, launch); err != nil {
		return err
	}
	return executor.removeWriter(ctx, id)
}

func validateRestoreCandidate(request RestoreCandidateRequest) error {
	if err := validateStage(request.Stage, request.Timeout); err != nil {
		return err
	}
	if ids.Validate(ids.KindRecoveryPoint, request.PointID) != nil ||
		!postgres16protocol.ValidDatabaseImage(
			request.ImageReference,
		) || !strings.Contains(request.ImageReference, "@sha256:") ||
		!workloadimage.LocalIDValid(request.ImageID) || request.ExpectedCatalogSHA256 == ([sha256.Size]byte{}) {
		return errs.New(
			errs.KindValidationFailed,
			"postgres restore candidate lacks pinned image or recovery point authority",
		)
	}
	return nil
}

func validateRestoreLaunch(request RestoreCandidateRequest, launch RestoreCandidateLaunch) error {
	if err := validateRestoreCandidate(request); err != nil {
		return err
	}
	if launch.PointID != request.PointID || !validContainerID(launch.ContainerID) ||
		launch.StageVolumeName != request.Stage.VolumeName() {
		return errs.New(
			errs.KindValidationFailed,
			"postgres restore candidate launch does not bind the recovery point and stage",
		)
	}
	return nil
}
