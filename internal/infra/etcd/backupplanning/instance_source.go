package backupplanning

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func prepareInstanceSource(ctx context.Context, resolve BackupInstanceSourceResolver, owner backingservices.BackupOwner,
	run backupruntime.BackupRunRecord, source backuppolicy.BackupSourceRecord, sourceRevision int64,
	connector *agentpb.BackupConnectorAuthority, encryption *agentpb.BackupEncryptionAuthority,
) (backupruntime.BackupRunSourceAttemptRecord, *agentpb.BackupStepAuthority, BackupInstanceSourceEvidence, error) {
	if resolve == nil {
		return backupruntime.BackupRunSourceAttemptRecord{}, nil, BackupInstanceSourceEvidence{}, errs.New(
			errs.KindStrategyNotImplemented, "instance backup requires an applied runtime and verified engine tooling")
	}
	selected, err := resolve(ctx, BackupInstanceSourceInput{
		ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID, ServiceID: owner.ServiceID,
		Adapter: owner.Adapter, ReadRevision: owner.ReadRevision,
	})
	if err != nil {
		return backupruntime.BackupRunSourceAttemptRecord{}, nil, BackupInstanceSourceEvidence{}, err
	}
	attempt, authority, err := sealInstanceSource(owner, run, source, sourceRevision, connector, encryption, selected)
	return attempt, authority, selected, err
}

func sealInstanceSource(owner backingservices.BackupOwner, run backupruntime.BackupRunRecord,
	source backuppolicy.BackupSourceRecord, sourceRevision int64, connector *agentpb.BackupConnectorAuthority,
	encryption *agentpb.BackupEncryptionAuthority, selected BackupInstanceSourceEvidence,
) (backupruntime.BackupRunSourceAttemptRecord, *agentpb.BackupStepAuthority, error) {
	instance, service, artifact := selected.Authority, selected.Fact, selected.Artifact
	if instance.GetRuntime() == nil || instance.GetStaging() == nil || service.GetService() == nil ||
		service.GetServiceId() != owner.ServiceID || !proto.Equal(instance.Runtime, service.Compose) ||
		service.GetPriorRuntimeIntent().
			GetKind() !=
			agentpb.BackupServiceRuntimeIntent_BACKUP_SERVICE_RUNTIME_INTENT_RUNNING ||
		artifact.GetOwnerId() != owner.EnvironmentID || artifact.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT {
		return backupruntime.BackupRunSourceAttemptRecord{}, nil, errs.New(
			errs.KindStateConflict,
			"applied database runtime authority changed",
		)
	}
	var format backupruntime.BackupRuntimeFormat
	switch {
	case owner.Adapter == "postgres" && instance.GetPostgres() != nil:
		format = backupruntime.BackupRuntimeFormatPostgresInstance
	case owner.Adapter == "mysql" && instance.GetMysql() != nil:
		format = backupruntime.BackupRuntimeFormatMySQLInstance
	default:
		return backupruntime.BackupRunSourceAttemptRecord{}, nil, errs.New(
			errs.KindStateConflict,
			"database tools differ from the selected Backing Service adapter",
		)
	}
	if selected.ManagedPrimaryRevision > owner.ReadRevision {
		return backupruntime.BackupRunSourceAttemptRecord{}, nil, errs.New(
			errs.KindStateConflict,
			"instance backup Managed installation is newer than its captured owner",
		)
	}
	attempt, err := newBackupSourceAttempt(run, source, sourceRevision, 0)
	if err != nil {
		return backupruntime.BackupRunSourceAttemptRecord{}, nil, err
	}
	attempt.TargetRevision = service.Service.ModRevision
	attempt.Format = format
	attempt.Snapshot.Instance = &backupruntime.BackupInstanceSourceSnapshot{
		BackingProjectID: owner.ProjectID, BackingEnvironmentID: owner.EnvironmentID, BackingServiceID: owner.ServiceID,
		BackingServiceRevision: service.Service.ModRevision, RuntimeRevision: instance.Runtime.ModRevision,
		RuntimeSHA256: hex.EncodeToString(instance.Runtime.Sha256), DockerDataVolumeName: instance.DockerDataVolumeName,
		ManagedPrimaryRevision: selected.ManagedPrimaryRevision,
		IntentRevision:         service.PriorRuntimeIntent.GetIntent().GetModRevision(),
		IntentSHA256:           hex.EncodeToString(service.PriorRuntimeIntent.GetIntent().GetSha256()),
		Format:                 format, AdapterContractVersion: instance.AdapterContractVersion,
		MaxTreeBytes: instance.Staging.MaxTreeBytes, MaxPlaintextBytes: instance.Staging.MaxPlaintextBytes,
		MaxEntries: instance.Staging.MaxEntries,
	}
	if err := attempt.Snapshot.Instance.BindManagedPostgresPrimary(instance.GetPostgres().GetManagedPrimary()); err != nil {
		return backupruntime.BackupRunSourceAttemptRecord{}, nil, err
	}
	sealed, err := executionplan.SealBackupStepAuthority(&agentpb.BackupStepAuthority{
		StepId: ids.New(ids.KindStep), ExecutionId: ids.NewULID(),
		StepDeadlineUnixNano: uint64(run.CreatedAt.Add(6 * time.Hour).UnixNano()),
		Operation: &agentpb.BackupStepAuthority_Capture{Capture: &agentpb.BackupCaptureAuthority{
			PointId: attempt.RecoveryPointID,
			Resource: &agentpb.BackupResourceIdentity{
				Kind: agentpb.BackupResourceKind_BACKUP_RESOURCE_KIND_BACKING_INSTANCE, ResourceId: owner.ServiceID,
				Resource: proto.CloneOf(service.Service),
			},
			Target: &agentpb.BackupObjectTarget{
				Connector: proto.CloneOf(connector),
				Bucket:    run.ConnectorBucket,
				ObjectKey: attempt.ObjectKey,
			},
			Encryption: proto.CloneOf(
				encryption,
			), Source: &agentpb.BackupCaptureAuthority_Instance{Instance: proto.CloneOf(instance)},
		}},
	})
	return attempt, sealed, err
}
