package pginstancebackup

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func (executor *Executor) verifyRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
) (RestoreCandidateEvidence, error) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		observed, err := executor.observeRestoreCandidate(ctx, request, launch)
		if err != nil {
			return RestoreCandidateEvidence{}, err
		}
		if !observed.State.Running || observed.State.Status != "running" || observed.State.StartedAt.IsZero() {
			return RestoreCandidateEvidence{}, errs.New(
				errs.KindStateConflict,
				"postgres restore candidate has not started an isolated recovery",
			)
		}
		value, err := executor.restoreCandidateCatalog(ctx, launch)
		if err == nil && len(strings.TrimSpace(string(value))) != 0 {
			return executor.restoreCandidateEvidence(ctx, request, launch, observed, value)
		}
		select {
		case <-ctx.Done():
			return RestoreCandidateEvidence{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (executor *Executor) restoreCandidateCatalog(ctx context.Context, launch RestoreCandidateLaunch) ([]byte, error) {
	// Avoid session libraries from the restored role/database defaults. Only
	// the isolated postgres peer can reach this Unix socket.
	return executor.docker(
		ctx,
		inspectionTime,
		"probe restore candidate",
		"container",
		"exec",
		"--user=70:70",
		"--env=PGOPTIONS=-c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path=",
		launch.ContainerID,
		"/usr/local/bin/psql",
		"--host="+restoreSocketDirectory,
		"--username=postgres",
		"--dbname=postgres",
		"--no-password",
		"--no-psqlrc",
		"--quiet",
		"--tuples-only",
		"--no-align",
		"--set=ON_ERROR_STOP=1",
		"--command",
		instanceCatalogQuery,
	)
}

func (executor *Executor) restoreCandidateEvidence(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch, before restoreCandidateInspection, output []byte,
) (RestoreCandidateEvidence, error) {
	defer clear(output)
	line := strings.TrimSuffix(string(output), "\n")
	version, _, _ := strings.Cut(line, "\t")
	catalog, err := parseCaptureCatalog(line, version)
	if err != nil || catalog.evidence.CatalogInventorySHA256 != request.ExpectedCatalogSHA256 {
		return RestoreCandidateEvidence{}, errs.New(
			errs.KindStateConflict,
			"recovered postgres candidate catalog differs from the selected recovery point",
		)
	}
	storage, err := executor.restoreCandidateStorage(ctx, request, launch)
	if err != nil {
		return RestoreCandidateEvidence{}, err
	}
	after, err := executor.observeRestoreCandidate(ctx, request, launch)
	if err != nil {
		return RestoreCandidateEvidence{}, err
	}
	if !after.State.Running || after.State.Status != "running" || !after.State.StartedAt.Equal(before.State.StartedAt) {
		return RestoreCandidateEvidence{}, errs.New(
			errs.KindStateConflict,
			"postgres restore candidate changed during recovery verification",
		)
	}
	return RestoreCandidateEvidence{ContainerID: launch.ContainerID, ImageID: request.ImageID,
		StartedAt: after.State.StartedAt, ServerVersion: catalog.evidence.SourceServerVersion,
		CatalogSHA256: catalog.evidence.CatalogInventorySHA256, Storage: storage}, nil
}

func (executor *Executor) restoreCandidateStorage(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
) (RestoreCandidateStorage, error) {
	volume, err := executor.observeVolume(ctx, request.Stage.VolumeName())
	if err != nil {
		return RestoreCandidateStorage{}, err
	}
	if err := executor.validateStageVolume(ctx, request.Stage, volume); err != nil {
		return RestoreCandidateStorage{}, err
	}
	payloadDevice, deviceErr := strconv.ParseUint(volume.Labels["com.groundplane.backup-instance.device"], 10, 64)
	payloadInode, inodeErr := strconv.ParseUint(volume.Labels["com.groundplane.backup-instance.inode"], 10, 64)
	if deviceErr != nil || inodeErr != nil || payloadInode == 0 {
		return RestoreCandidateStorage{}, errs.New(
			errs.KindStateConflict,
			"postgres restore stage has no verified filesystem identity",
		)
	}
	value, err := executor.docker(ctx, inspectionTime, "inspect restore storage", "container", "exec", "--user=70:70",
		launch.ContainerID, "/bin/busybox", "stat", "-c", "%d %i %u %g %f", restoreClusterPath)
	if err != nil {
		return RestoreCandidateStorage{}, err
	}
	fields := strings.Fields(string(value))
	if len(fields) != 5 {
		return RestoreCandidateStorage{}, errs.New(
			errs.KindStateConflict,
			"postgres restore database storage inspection is invalid",
		)
	}
	dataDevice, dataDeviceErr := strconv.ParseUint(fields[0], 10, 64)
	dataInode, dataInodeErr := strconv.ParseUint(fields[1], 10, 64)
	mode, modeErr := strconv.ParseUint(fields[4], 16, 32)
	if dataDeviceErr != nil || dataInodeErr != nil || modeErr != nil || dataDevice != payloadDevice || dataInode == 0 ||
		dataInode == payloadInode ||
		fields[2] != "70" ||
		fields[3] != "70" ||
		mode != 0o40700 && mode != 0o40750 {
		return RestoreCandidateStorage{}, errs.New(
			errs.KindStateConflict,
			"postgres restore database storage ownership or device changed",
		)
	}
	return RestoreCandidateStorage{
		Stage:         request.Stage,
		DockerVolume:  volume.Name,
		PayloadDevice: payloadDevice,
		PayloadInode:  payloadInode,
		DataDirectory: restoreDataDirectory,
		DataDevice:    dataDevice,
		DataInode:     dataInode,
	}, nil
}
