package backupruntime

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/checkpointdelivery"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func instanceStageSpec(taskID, attemptID string, authority instanceCaptureAuthority) instancestage.Spec {
	engine := instancestage.Postgres
	if authority.mysql != nil {
		engine = instancestage.MySQL
	}
	return instancestage.Spec{TaskID: taskID, AttemptID: attemptID, Engine: engine}
}

func runInstanceCapture(
	ctx context.Context,
	assignment *agentpb.BackupWorkAssignment,
	ordinal uint32,
	publisher *checkpointdelivery.BackupSource,
	manager *instancestage.Manager,
	spec instancestage.Spec,
	authority instanceCaptureAuthority,
	resume *agentpb.BackupCaptureResume,
	captured *CaptureStage,
	exchange SourceExchange,
) (_ *agentpb.BackupInstanceArchiveEvidence, resultErr error) {
	observed := resume.GetInstanceObserved()
	if resume.GetInstanceStart() == nil {
		var current *agentpb.BackupInstanceContainerObserved
		var err error
		if spec.Engine == instancestage.Postgres {
			_, current, err = observeInstancePostgres(ctx, authority)
		} else {
			_, current, err = observeInstanceMySQL(ctx, authority)
		}
		if err != nil {
			return nil, err
		}
		if observed == nil {
			if err := publisher.InstanceContainerObserved(ctx, current); err != nil {
				return nil, err
			}
			observed = current
		} else if !proto.Equal(observed, current) {
			return nil, invalidInstanceObservation()
		}
	}
	if err := validateRetainedInstanceRuntime(authority, observed); err != nil {
		return nil, err
	}
	instance := authority.capture.GetInstance()
	if spec.Engine == instancestage.Postgres {
		executor, err := pginstancebackup.New(runner.New(nil), authority.postgresTools)
		if err != nil {
			return nil, err
		}
		request := postgresInstanceRequest(ctx, spec, authority, observed)
		return captureInstanceStage(ctx, manager, spec, resume.GetInstanceStart(),
			func(ctx context.Context, start *agentpb.BackupInstanceCaptureStart) (instanceCatalog, error) {
				return runPostgresInstance(ctx, executor, request, start, publisher)
			}, captured, backupobject.SourceFormatPostgresInstance,
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1, instance)
	}
	executor, err := mysqlinstancebackup.New()
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := executor.Close(); closeErr != nil {
			resultErr = errs.WrapJoined(errs.KindInternal, resultErr, closeErr)
		}
	}()
	request := mysqlInstanceRequest(spec, authority, observed)
	return captureInstanceStage(ctx, manager, spec, resume.GetInstanceStart(),
		func(ctx context.Context, start *agentpb.BackupInstanceCaptureStart) (instanceCatalog, error) {
			return runMySQLInstance(ctx, executor, request, start, publisher, assignment.Attempt, ordinal, exchange,
				instance.GetMysql().GetBackupAccount())
		}, captured, backupobject.SourceFormatMySQLInstance,
		agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1, instance)
}

func runPostgresInstance(
	ctx context.Context,
	executor *pginstancebackup.Executor,
	request pginstancebackup.CaptureRequest,
	start *agentpb.BackupInstanceCaptureStart,
	publisher *checkpointdelivery.BackupSource,
) (instanceCatalog, error) {
	var evidence pginstancebackup.CatalogEvidence
	var err error
	if start == nil {
		if err := executor.RetireUnacknowledged(ctx, request); err != nil {
			return instanceCatalog{}, err
		}
		evidence, err = executor.Capture(
			ctx,
			request,
			func(ctx context.Context, value pginstancebackup.CaptureStart) error {
				return publisher.InstanceCaptureStart(ctx, &agentpb.BackupInstanceCaptureStart{
					PointId: value.PointID, ToolContainerId: value.ToolContainerID,
					DockerStagingVolumeName: value.DockerStagingVolumeName,
				})
			},
		)
	} else {
		evidence, err = executor.Resume(ctx, request, postgresInstanceStart(start))
	}
	return instanceCatalog{
		evidence.SourceServerVersion,
		evidence.BackupToolVersion,
		evidence.CatalogInventorySHA256,
	}, err
}

type mysqlInstanceRecorder struct {
	source *checkpointdelivery.BackupSource
}

func (recorder mysqlInstanceRecorder) RecordMySQLInstanceBackupLaunch(
	ctx context.Context,
	launch mysqlinstancebackup.Launch,
) error {
	return recorder.source.InstanceCaptureStart(ctx, &agentpb.BackupInstanceCaptureStart{
		PointId: launch.Request.PointID, ToolContainerId: launch.HelperID, DockerStagingVolumeName: launch.Request.StagingVolume,
	})
}

func runMySQLInstance(ctx context.Context, executor *mysqlinstancebackup.Executor, request mysqlinstancebackup.Request,
	start *agentpb.BackupInstanceCaptureStart, publisher *checkpointdelivery.BackupSource,
	attempt *agentpb.WorkAttemptIdentity, ordinal uint32, exchange SourceExchange, account string,
) (instanceCatalog, error) {
	var launch mysqlinstancebackup.Launch
	var err error
	if start == nil {
		if err := executor.RetireUnacknowledged(ctx, request); err != nil {
			return instanceCatalog{}, err
		}
		err = exchange.ConsumeBackupSecret(
			ctx,
			attempt,
			ordinal,
			agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_MYSQL_INSTANCE_BACKUP_PASSWORD,
			func(password []byte) error {
				var launchErr error
				launch, launchErr = executor.Run(
					ctx,
					request,
					mysqlinstancebackup.Credential{User: account, Password: password},
					mysqlInstanceRecorder{source: publisher},
				)
				return launchErr
			},
		)
	} else {
		launch, err = retainedMySQLInstance(request, start)
	}
	if err != nil {
		return instanceCatalog{}, err
	}
	evidence, err := executor.Resume(ctx, request, launch)
	if err != nil {
		return instanceCatalog{}, err
	}
	var inventory [32]byte
	count, err := hex.Decode(inventory[:], []byte(evidence.CatalogInventorySHA256))
	if err != nil || count != len(inventory) {
		return instanceCatalog{}, invalidDatabaseStaging()
	}
	return instanceCatalog{evidence.SourceServerVersion, evidence.BackupToolVersion, inventory}, nil
}

func validateRetainedInstanceRuntime(
	authority instanceCaptureAuthority,
	observed *agentpb.BackupInstanceContainerObserved,
) error {
	if observed.GetDatabaseStartedAt() == nil || observed.GetDatabaseStartedAt().CheckValid() != nil {
		return invalidInstanceObservation()
	}
	expected, err := authority.observe(
		observed.GetDatabaseContainerId(),
		instanceImageID(observed.GetDatabaseImageIdSha256()),
		observed.GetDatabaseStartedAt().AsTime(),
		observed.GetDockerSocketVolumeName(),
		observed.GetMysqlServerUuid(),
	)
	if err != nil || !proto.Equal(expected, observed) {
		return invalidInstanceObservation()
	}
	return nil
}

func instanceImageID(digest []byte) string { return "sha256:" + hex.EncodeToString(digest) }

func postgresInstanceRequest(ctx context.Context, spec instancestage.Spec, authority instanceCaptureAuthority,
	observed *agentpb.BackupInstanceContainerObserved,
) pginstancebackup.CaptureRequest {
	timeout := 6 * time.Hour
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(deadline))
	}
	return pginstancebackup.CaptureRequest{PointID: authority.capture.GetPointId(), Stage: spec, Timeout: timeout,
		Source: pginstancebackup.Source{ContainerID: observed.GetDatabaseContainerId(),
			ImageID: instanceImageID(
				observed.GetDatabaseImageIdSha256(),
			), StartedAt: observed.GetDatabaseStartedAt().AsTime(),
			Socket: *authority.postgres.Socket}}
}

func postgresInstanceStart(start *agentpb.BackupInstanceCaptureStart) pginstancebackup.CaptureStart {
	return pginstancebackup.CaptureStart{PointID: start.GetPointId(), ToolContainerID: start.GetToolContainerId(),
		DockerStagingVolumeName: start.GetDockerStagingVolumeName()}
}

func mysqlInstanceRequest(spec instancestage.Spec, authority instanceCaptureAuthority,
	observed *agentpb.BackupInstanceContainerObserved,
) mysqlinstancebackup.Request {
	tool := authority.capture.GetInstance().GetMysql()
	return mysqlinstancebackup.Request{
		Operation:          mysqlinstancebackup.Capture,
		TaskID:             spec.TaskID,
		AttemptID:          spec.AttemptID,
		PointID:            authority.capture.GetPointId(),
		StagingVolume:      spec.VolumeName(),
		ToolImageReference: tool.GetToolImageReference(),
		ToolImageID:        instanceImageID(tool.GetToolLocalImageIdSha256()),
		ExcludedUsers:      tool.GetExcludedAccounts(),
		Runtime: mysqlinstancebackup.Runtime{
			ContainerID: observed.GetDatabaseContainerId(),
			StartedAt:   observed.GetDatabaseStartedAt().AsTime(),
			ImageID:     instanceImageID(observed.GetDatabaseImageIdSha256()),
			ServiceID:   observed.GetServiceId(),
			ServerUUID:  observed.GetMysqlServerUuid(),
			DataVolume:  observed.GetDockerDataVolumeName(),
		},
	}
}

func retainedMySQLInstance(
	request mysqlinstancebackup.Request,
	start *agentpb.BackupInstanceCaptureStart,
) (mysqlinstancebackup.Launch, error) {
	if start.GetPointId() != request.PointID || start.GetDockerStagingVolumeName() != request.StagingVolume {
		return mysqlinstancebackup.Launch{}, invalidDatabaseStaging()
	}
	return mysqlinstancebackup.RetainedLaunch(request, start.GetToolContainerId())
}

func retireInstanceCapture(ctx context.Context, manager *instancestage.Manager, spec instancestage.Spec,
	authority instanceCaptureAuthority, resume *agentpb.BackupCaptureResume,
) error {
	present, err := manager.VolumePresent(ctx, spec)
	if err != nil {
		return err
	}
	start := resume.GetInstanceStart()
	if present || start != nil {
		observed := resume.GetInstanceObserved()
		if err := validateRetainedInstanceRuntime(authority, observed); err != nil {
			return err
		}
		if spec.Engine == instancestage.Postgres {
			if err := retirePostgresInstance(ctx, authority, postgresInstanceRequest(ctx, spec, authority, observed), start); err != nil {
				return err
			}
		} else if err := retireMySQLInstance(ctx, mysqlInstanceRequest(spec, authority, observed), start); err != nil {
			return err
		}
	}
	return manager.Remove(ctx, spec)
}

func retirePostgresInstance(
	ctx context.Context,
	authority instanceCaptureAuthority,
	request pginstancebackup.CaptureRequest,
	start *agentpb.BackupInstanceCaptureStart,
) error {
	executor, err := pginstancebackup.New(runner.New(nil), authority.postgresTools)
	if err != nil {
		return err
	}
	if start == nil {
		return executor.RetireUnacknowledged(ctx, request)
	}
	return executor.Retire(ctx, request, postgresInstanceStart(start))
}

func retireMySQLInstance(
	ctx context.Context,
	request mysqlinstancebackup.Request,
	start *agentpb.BackupInstanceCaptureStart,
) error {
	executor, err := mysqlinstancebackup.New()
	if err != nil {
		return err
	}
	retireErr := reconcileMySQLWriter(ctx, executor, request, start)
	if closeErr := executor.Close(); closeErr != nil {
		return errs.WrapJoined(errs.KindInternal, retireErr, closeErr)
	}
	return retireErr
}

func reconcileMySQLWriter(
	ctx context.Context,
	executor *mysqlinstancebackup.Executor,
	request mysqlinstancebackup.Request,
	start *agentpb.BackupInstanceCaptureStart,
) error {
	if start == nil {
		return executor.RetireUnacknowledged(ctx, request)
	}
	launch, err := retainedMySQLInstance(request, start)
	if err != nil {
		return err
	}
	return executor.Retire(ctx, request, launch)
}
