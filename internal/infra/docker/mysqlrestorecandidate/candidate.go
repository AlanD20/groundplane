// Package mysqlrestorecandidate prepares isolated managed MySQL 8.4 runtimes
// for instance restore. It does not own endpoint promotion or serving state.
package mysqlrestorecandidate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
)

var dockerID = regexp.MustCompile(`^[0-9a-f]{64}$`)
var bootstrapSecret = regexp.MustCompile(`^[a-zA-Z0-9_-]{32,128}$`)

type Request = mysql84protocol.InstanceCandidateRequest

// Launch binds the exact boot container, network and independent data volume.
// It contains only immutable execution authority and no credential material.
type Launch struct {
	ContainerID, NetworkID, DataVolume, RequestSHA256 string
}

// LaunchRecorder commits the exact candidate before Bootstrap permits start.
// The owner must reject changes to an already accepted launch for an attempt.
type LaunchRecorder func(context.Context, Launch) error

type BootEvidence struct {
	Runtime       mysqlinstancebackup.Runtime
	ServerVersion string
}

type Executor struct {
	docker   engine
	commands runner.Runner
}

func New() (*Executor, error) {
	docker, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return &Executor{docker: docker, commands: runner.New(nil)}, nil
}

func (executor *Executor) Close() error {
	return executor.docker.Close()
}

// Prepare creates fresh private resources and boots only after the recorder
// acknowledges the exact prepared candidate. A lost reply leaves discovery
// and retirement to the Task owner; no resource is implicitly reused.
func (executor *Executor) Prepare(
	ctx context.Context,
	request Request,
	password []byte,
	record LaunchRecorder,
) (Launch, BootEvidence, error) {
	if !validRequest(request) || !bootstrapSecret.Match(password) || record == nil {
		return Launch{}, BootEvidence{}, invalid("MySQL restore candidate authority or bootstrap credential is invalid")
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return Launch{}, BootEvidence{}, invalid("MySQL restore candidate bootstrap requires a deadline")
	}
	launch, err := executor.create(ctx, request)
	if err != nil {
		return launch, BootEvidence{}, err
	}
	if err := executor.requireUnstarted(ctx, request, launch); err != nil {
		return launch, BootEvidence{}, err
	}
	if err := record(ctx, launch); err != nil {
		return launch, BootEvidence{}, err
	}
	if err := executor.requireUnstarted(ctx, request, launch); err != nil {
		return launch, BootEvidence{}, err
	}
	if err := executor.bootstrap(ctx, launch, password); err != nil {
		return launch, BootEvidence{}, err
	}
	evidence, err := executor.ResumeBoot(ctx, request, launch, password)
	return launch, evidence, err
}

// ResumeBoot inspects the exact prior container and waits for authenticated
// empty-instance readiness. It never writes the password again or starts a
// container that Docker still describes as created.
func (executor *Executor) ResumeBoot(
	ctx context.Context,
	request Request,
	launch Launch,
	password []byte,
) (BootEvidence, error) {
	if _, bounded := ctx.Deadline(); !bounded || !bootstrapSecret.Match(password) {
		return BootEvidence{}, invalid(
			"MySQL restore candidate observation requires a deadline and bootstrap credential",
		)
	}
	if err := validateLaunch(request, launch); err != nil {
		return BootEvidence{}, err
	}
	ticker := time.NewTicker(400 * time.Millisecond)
	defer ticker.Stop()
	for {
		before, err := executor.observe(ctx, request, launch)
		if err != nil {
			return BootEvidence{}, err
		}
		if !before.running {
			return BootEvidence{}, stateError(ctx, "MySQL restore candidate has not started an isolated bootstrap")
		}
		values, ready, err := executor.probe(ctx, launch.ContainerID, password)
		if err != nil {
			return BootEvidence{}, err
		}
		if ready {
			if values.schemas != 0 {
				return BootEvidence{}, stateError(ctx, "MySQL restore candidate is already populated")
			}
			after, err := executor.observe(ctx, request, launch)
			if err != nil {
				return BootEvidence{}, err
			}
			if !after.running || !after.startedAt.Equal(before.startedAt) {
				return BootEvidence{}, stateError(ctx, "MySQL restore candidate changed during bootstrap verification")
			}
			return evidenceFor(request, launch, after.startedAt, values), nil
		}
		select {
		case <-ctx.Done():
			return BootEvidence{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

// RestoreRequest constructs the closed loader authority for this exact boot.
// The archive stage is separate from the candidate's new writable data volume.
func (executor *Executor) RestoreRequest(ctx context.Context, request Request, launch Launch, boot BootEvidence,
	toolReference, toolID string, excludedUsers []string,
) (mysqlinstancebackup.Request, error) {
	if err := validateLaunch(request, launch); err != nil {
		return mysqlinstancebackup.Request{}, err
	}
	observation, err := executor.observe(ctx, request, launch)
	if err != nil {
		return mysqlinstancebackup.Request{}, err
	}
	if !observation.running || !mysql84protocol.ValidInstanceUUID(boot.Runtime.ServerUUID) ||
		mysql84protocol.ValidateObservedServerVersion(boot.ServerVersion) != nil ||
		!equalRuntime(
			boot.Runtime,
			evidenceFor(request, launch, observation.startedAt, probeResult{uuid: boot.Runtime.ServerUUID}).Runtime,
		) {
		return mysqlinstancebackup.Request{}, stateError(
			ctx,
			"MySQL restore loader candidate differs from the verified boot",
		)
	}
	return mysqlinstancebackup.Request{
		Operation: mysqlinstancebackup.Restore, TaskID: request.TaskID, AttemptID: request.AttemptID, PointID: request.PointID,
		Runtime: boot.Runtime, ToolImageReference: toolReference, ToolImageID: toolID,
		StagingVolume: (instancestage.Spec{TaskID: request.TaskID, AttemptID: request.AttemptID, Engine: instancestage.MySQL}).VolumeName(),
		ExcludedUsers: append(
			[]string(nil),
			excludedUsers...), ExpectedCatalogInventorySHA256: request.ExpectedCatalogInventorySHA256,
	}, nil
}

func equalRuntime(first, second mysqlinstancebackup.Runtime) bool {
	first.StartedAt, second.StartedAt = first.StartedAt.UTC(), second.StartedAt.UTC()
	return first == second
}

func evidenceFor(request Request, launch Launch, startedAt time.Time, probe probeResult) BootEvidence {
	return BootEvidence{Runtime: mysqlinstancebackup.Runtime{
		ContainerID: launch.ContainerID, ImageID: request.ImageID, StartedAt: startedAt, ServiceID: request.ServiceID,
		ServerUUID: probe.uuid, DataVolume: launch.DataVolume, IsolationNetwork: launch.NetworkID,
	}, ServerVersion: probe.version}
}

func validRequest(request Request) bool {
	return ids.Validate(ids.KindTask, request.TaskID) == nil &&
		ids.Validate(ids.KindAttempt, request.AttemptID) == nil &&
		ids.Validate(ids.KindRecoveryPoint, request.PointID) == nil &&
		ids.Validate(ids.KindService, request.ServiceID) == nil &&
		backingcatalog.ValidImage("mysql", "8.4", request.ImageReference) &&
		strings.Contains(request.ImageReference, "@sha256:") &&
		workloadimage.LocalIDValid(request.ImageID) &&
		dockerID.MatchString(request.ExpectedCatalogInventorySHA256) &&
		request.ExpectedCatalogInventorySHA256 != strings.Repeat("0", 2*sha256.Size)
}

func requestDigest(request Request) (string, error) {
	hash, err := request.Digest()
	if err != nil {
		return "", invalid("encode MySQL restore candidate authority")
	}
	return hex.EncodeToString(hash[:]), nil
}

func validateLaunch(request Request, launch Launch) error {
	digest, err := requestDigest(request)
	if err != nil || !validRequest(request) || launch.RequestSHA256 != digest ||
		launch.DataVolume != dataVolume(request) ||
		!dockerID.MatchString(launch.ContainerID) ||
		!dockerID.MatchString(launch.NetworkID) {
		return invalid("MySQL restore candidate launch differs from the sealed request")
	}
	return nil
}

func invalid(message string) error { return errs.New(errs.KindValidationFailed, message) }

func stateError(ctx context.Context, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errs.New(errs.KindStateConflict, message)
}
