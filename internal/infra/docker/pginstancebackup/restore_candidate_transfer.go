package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"path/filepath"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/composekey"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RestoreCandidateVolumeTarget binds the immutable candidate and prior Volume
// identities to the Backing Service's authorized Environment volume directory.
// VolumeRoot comes from local Agent policy.
type RestoreCandidateVolumeTarget struct {
	VolumeRoot          string
	BackingServiceID    string
	EnvironmentID       string
	AuthorizedVolumeDir string
	CandidateVolumeID   string
	CandidateComposeKey string
	PriorVolumeID       string
	PriorComposeKey     string
}

type RestoreCandidateTransfer struct {
	VolumeID     string
	DockerVolume string
	DataDevice   uint64
	DataInode    uint64
}

// TransferRestoreCandidateStorage installs the previously verified data inode
// at the new managed Volume location before Compose can create or use it.
// Keep the stage lease and stopped candidate until the transfer is acknowledged.
func (executor *Executor) TransferRestoreCandidateStorage(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch, shutdown RestoreCandidateShutdown, target RestoreCandidateVolumeTarget,
	stage *instancestage.Stage,
) (RestoreCandidateTransfer, error) {
	if err := validateRestoreVerification(request, launch, shutdown.Verified); err != nil {
		return RestoreCandidateTransfer{}, err
	}
	if shutdown.ControlSHA256 == ([sha256.Size]byte{}) || !shutdown.FinishedAt.After(shutdown.Verified.StartedAt) {
		return RestoreCandidateTransfer{}, restoreShutdownConflict()
	}
	if err := target.validate(); err != nil {
		return RestoreCandidateTransfer{}, err
	}
	if request.Stage.PostgresRestore != (instancestage.PostgresRestoreTarget{VolumeRoot: target.VolumeRoot, VolumeDir: target.AuthorizedVolumeDir}) {
		return RestoreCandidateTransfer{}, errs.New(
			errs.KindStateConflict,
			"PostgreSQL restore stage belongs to another volume mount",
		)
	}
	observed, err := executor.observeRestoreCandidate(ctx, request, launch)
	if err != nil {
		return RestoreCandidateTransfer{}, err
	}
	if !cleanRestoreCandidateExit(observed.State, shutdown.Verified.StartedAt) ||
		!observed.State.FinishedAt.Equal(shutdown.FinishedAt) {
		return RestoreCandidateTransfer{}, restoreShutdownConflict()
	}
	initiallyBound, err := executor.observeRestoreTarget(ctx, target)
	if err != nil {
		return RestoreCandidateTransfer{}, err
	}
	err = transferRestoreData(ctx, target, stage, shutdown.Verified.Storage, func(ctx context.Context) error {
		// A bound volume can only be an exact replay of previous adoption.
		// The filesystem invokes this callback only while the source still exists.
		if initiallyBound {
			return restoreTargetConflict()
		}
		control, err := executor.restoreShutdownControl(ctx, request)
		if err != nil {
			return err
		}
		if control != shutdown.ControlSHA256 {
			return restoreShutdownConflict()
		}
		after, err := executor.observeRestoreCandidate(ctx, request, launch)
		if err != nil {
			return err
		}
		if !cleanRestoreCandidateExit(after.State, shutdown.Verified.StartedAt) ||
			!after.State.FinishedAt.Equal(shutdown.FinishedAt) {
			return restoreShutdownConflict()
		}
		bound, err := executor.observeRestoreTarget(ctx, target)
		if err != nil {
			return err
		}
		if bound {
			return restoreTargetConflict()
		}
		return nil
	})
	if err != nil {
		return RestoreCandidateTransfer{}, err
	}
	if _, err := executor.observeRestoreTarget(ctx, target); err != nil {
		return RestoreCandidateTransfer{}, err
	}
	return RestoreCandidateTransfer{
		VolumeID:     target.CandidateVolumeID,
		DockerVolume: restoreManagedVolumeName(target.CandidateVolumeID),
		DataDevice:   shutdown.Verified.Storage.DataDevice,
		DataInode:    shutdown.Verified.Storage.DataInode,
	}, nil
}

func (target RestoreCandidateVolumeTarget) validate() error {
	scope, err := environmentpath.Parse(target.VolumeRoot, target.AuthorizedVolumeDir)
	if err != nil || scope.ProjectKind != environmentpath.ProjectKindBacking ||
		scope.ProjectID != target.BackingServiceID ||
		scope.EnvironmentID != target.EnvironmentID ||
		ids.Validate(ids.KindVolume, target.CandidateVolumeID) != nil ||
		target.CandidateComposeKey != "db-"+strings.ToLower(target.CandidateVolumeID) ||
		target.PriorVolumeID == target.CandidateVolumeID ||
		target.PriorComposeKey == target.CandidateComposeKey ||
		!validPriorRestoreVolume(target.PriorVolumeID, target.PriorComposeKey) {
		return errs.New(
			errs.KindValidationFailed,
			"postgres restore transfer requires a separate authorized Backing Service volume",
		)
	}
	return nil
}

func validPriorRestoreVolume(id, key string) bool {
	if id == "" {
		return key == ""
	}
	return ids.Validate(ids.KindVolume, id) == nil && composekey.Validate(key) == nil && key != "." && key != ".." &&
		len(key) <= 255
}

func restoreManagedVolumeName(id string) string { return "gp_vol_" + strings.ToLower(id) }

func (executor *Executor) observeRestoreTarget(ctx context.Context, target RestoreCandidateVolumeTarget) (bool, error) {
	candidateName := restoreManagedVolumeName(target.CandidateVolumeID)
	bound, err := executor.restoreVolumeExists(ctx, candidateName)
	if err != nil {
		return false, err
	}
	if bound {
		volume, err := executor.observeVolume(ctx, candidateName)
		if err != nil {
			return false, err
		}
		if !restoreBindOptionsMatch(volume, target.AuthorizedVolumeDir, target.CandidateComposeKey) ||
			volume.Labels["com.groundplane.managed"] != "true" || volume.Labels["com.groundplane.kind"] != "volume" ||
			volume.Labels["com.groundplane.project-id"] != target.BackingServiceID ||
			volume.Labels["com.groundplane.environment-id"] != target.EnvironmentID ||
			volume.Labels["com.docker.compose.project"] != "gp-"+strings.ToLower(target.EnvironmentID) ||
			volume.Labels["com.docker.compose.volume"] != target.CandidateComposeKey {
			return false, restoreTargetConflict()
		}
	}
	if target.PriorVolumeID == "" {
		return bound, nil
	}
	priorName := restoreManagedVolumeName(target.PriorVolumeID)
	priorExists, err := executor.restoreVolumeExists(ctx, priorName)
	if err != nil || !priorExists {
		return bound, err
	}
	prior, err := executor.observeVolume(ctx, priorName)
	if err != nil {
		return false, err
	}
	if !restoreBindOptionsMatch(prior, target.AuthorizedVolumeDir, target.PriorComposeKey) {
		return false, errs.New(
			errs.KindStateConflict,
			"postgres restore prior Docker volume has a different storage binding",
		)
	}
	return bound, nil
}

func restoreBindOptionsMatch(volume instancestage.Volume, directory, key string) bool {
	return len(volume.Options) == 3 && volume.Options["type"] == "none" && volume.Options["o"] == "bind" &&
		volume.Options["device"] == filepath.Join(directory, key)
}

func restoreTargetConflict() error {
	return errs.New(
		errs.KindStateConflict,
		"postgres restore volume target is occupied, foreign, or on another filesystem",
	)
}

func (executor *Executor) restoreVolumeExists(ctx context.Context, name string) (bool, error) {
	output, err := executor.docker(
		ctx,
		inspectionTime,
		"find exact Docker volume",
		"volume",
		"ls",
		"--filter=name="+name,
		"--format",
		"{{.Name}}",
	)
	if err != nil {
		return false, err
	}
	if len(output) >= maximumOutput || len(output) != 0 && output[len(output)-1] != '\n' {
		return false, errs.New(errs.KindStateConflict, "postgres restore Docker volume listing was incomplete")
	}
	for observed := range strings.SplitSeq(strings.TrimSuffix(string(output), "\n"), "\n") {
		if observed == name {
			return true, nil
		}
	}
	return false, nil
}
