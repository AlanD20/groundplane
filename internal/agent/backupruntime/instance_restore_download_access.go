package backupruntime

import (
	"bytes"
	"context"
	"io"
	"sync"

	"github.com/AlanD20/groundplane/internal/agent/backupartifact"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/internal/infra/s3compatible"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InstanceRestoreDownloadExchange interface {
	RegisterInstanceRestoreSecrets(*agentpb.WorkAttemptIdentity, backingchange.Plan, backingchange.Effect, []byte) error
	RequestBackupSecrets(context.Context, *agentpb.WorkAttemptIdentity, uint32) error
	ConsumeBackupSecret(context.Context, *agentpb.WorkAttemptIdentity, uint32,
		agentpb.BackupSecretSlotPurpose, func([]byte) error) error
	ReleaseBackupSecrets(string)
}

// NewInstanceRestoreDownloadAccess binds one lazy source download to an
// authenticated Start and the acknowledged initial candidate grant. The
// dispatcher supplies a source stage from its confined staging owner and
// retains ownership of that stage on every return path.
func NewInstanceRestoreDownloadAccess(
	started workexecution.Attempt,
	plan backingchange.Plan,
	effect backingchange.Effect,
	grantRevision int64,
	encoded []byte,
	exchange InstanceRestoreDownloadExchange,
) (func(context.Context, *backupstage.Stage) (backupartifact.DownloadInput, func(), error), error) {
	if exchange == nil || started.StartedAt == nil || grantRevision <= 0 {
		return nil, invalidInstanceRestoreDownloadAccess()
	}
	encoded = bytes.Clone(encoded)
	if plan.PriorRuntime != nil {
		prior := *plan.PriorRuntime
		plan.PriorRuntime = &prior
	}
	if plan.PriorAbsence != nil {
		absence := *plan.PriorAbsence
		plan.PriorAbsence = &absence
	}
	artifact, _, err := executionplan.OpenBackingInstanceRestoreSecretSource(started, plan, effect, encoded)
	if err != nil {
		return nil, err
	}
	reference := *plan.RestoreArtifact
	plan.RestoreArtifact = &reference
	var authority *backupartifact.RestoreAuthority
	if plan.Operation == backingchange.ReplaceWithDatabase {
		authority, err = backupartifact.NewPostgresLogicalReplacementAuthority(plan, artifact)
	} else {
		authority, err = openInstanceRestoreArchiveAuthority(plan, encoded)
	}
	if err != nil {
		return nil, err
	}
	attempt, err := workexecution.EncodeAgentAttempt(started)
	if err != nil {
		return nil, err
	}
	var used sync.Once
	return func(ctx context.Context, stage *backupstage.Stage) (backupartifact.DownloadInput, func(), error) {
		if ctx == nil || stage == nil {
			return backupartifact.DownloadInput{}, nil, invalidInstanceRestoreDownloadAccess()
		}
		if err := ctx.Err(); err != nil {
			return backupartifact.DownloadInput{}, nil, err
		}
		owned := false
		used.Do(func() { owned = true })
		if !owned {
			return backupartifact.DownloadInput{}, nil, invalidInstanceRestoreDownloadAccess()
		}
		return openInstanceDownloadSlots(ctx, started, attempt, plan, effect, encoded, artifact,
			authority, stage, exchange)
	}, nil
}

func openInstanceDownloadSlots(
	ctx context.Context,
	started workexecution.Attempt,
	attempt *agentpb.WorkAttemptIdentity,
	plan backingchange.Plan,
	effect backingchange.Effect,
	encoded []byte,
	artifact *agentpb.BackupInstanceRestoreArtifact,
	authority *backupartifact.RestoreAuthority,
	stage *backupstage.Stage,
	exchange InstanceRestoreDownloadExchange,
) (backupartifact.DownloadInput, func(), error) {
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	if err := ctx.Err(); err != nil {
		cancel()
		return backupartifact.DownloadInput{}, nil, err
	}
	if err := exchange.RegisterInstanceRestoreSecrets(attempt, plan, effect, encoded); err != nil {
		cancel()
		return backupartifact.DownloadInput{}, nil, err
	}
	var identity []byte
	release := sync.OnceFunc(func() {
		cancel()
		exchange.ReleaseBackupSecrets(started.ID)
		clear(identity)
	})
	if err := exchange.RequestBackupSecrets(ctx, attempt, 0); err != nil {
		release()
		return backupartifact.DownloadInput{}, nil, err
	}
	if artifact.GetEncryption().GetKind() == agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE {
		if err := exchange.ConsumeBackupSecret(ctx, attempt, 0,
			agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_CURRENT_AGE_IDENTITY, func(value []byte) error {
				if _, err := ageinfra.IdentityRecipient(value, artifact.GetEncryption().GetRecipientSha256()); err != nil {
					return err
				}
				identity = bytes.Clone(value)
				return nil
			}); err != nil {
			release()
			return backupartifact.DownloadInput{}, nil, err
		}
	}
	object := artifact.GetObject()
	connector := object.GetConnector()
	store := &instanceRestoreReadStore{lifetime: ctx, attempt: attempt, exchange: exchange, authority: authority,
		config: s3compatible.Config{Endpoint: connector.GetCanonicalEndpointUrl(), Bucket: object.GetBucket(),
			Prefix: connector.GetPrefix(), Region: connector.GetRegion(), PathStyle: connector.GetPathStyle()}}
	return backupartifact.DownloadInput{Stage: stage, Store: store, Identity: identity}, release, nil
}

type instanceRestoreReadStore struct {
	lifetime  context.Context
	attempt   *agentpb.WorkAttemptIdentity
	exchange  InstanceRestoreDownloadExchange
	authority *backupartifact.RestoreAuthority
	config    s3compatible.Config
	used      sync.Once
}

func (store *instanceRestoreReadStore) GetExact(
	ctx context.Context,
	object backupobject.Object,
	destination io.Writer,
) error {
	if ctx == nil || destination == nil || !store.authority.MatchesInstanceRead(object) || store.lifetime.Err() != nil {
		return invalidInstanceRestoreDownloadAccess()
	}
	owned := false
	store.used.Do(func() { owned = true })
	if !owned {
		return invalidInstanceRestoreDownloadAccess()
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(store.lifetime, cancel)
	defer stop()
	defer cancel()
	return store.exchange.ConsumeBackupSecret(ctx, store.attempt, 0,
		agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_S3_ACCESS_KEY, func(access []byte) error {
			return store.exchange.ConsumeBackupSecret(ctx, store.attempt, 0,
				agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_S3_SECRET_KEY, func(secret []byte) error {
					config := store.config
					config.AccessKey, config.SecretKey = string(access), string(secret)
					return s3compatible.ReadExact(ctx, config, object, destination)
				})
		})
}

func (*instanceRestoreReadStore) PutExact(
	context.Context,
	backupobject.Artifact,
	io.ReaderAt,
) (backupobject.Object, error) {
	return backupobject.Object{}, invalidInstanceRestoreDownloadAccess()
}

func (*instanceRestoreReadStore) HeadExact(
	context.Context,
	backupobject.Artifact,
	*backupobject.Discriminator,
) (backupobject.HeadResult, error) {
	return backupobject.HeadResult{}, invalidInstanceRestoreDownloadAccess()
}

func (*instanceRestoreReadStore) DeleteExact(context.Context, backupobject.Object) error {
	return invalidInstanceRestoreDownloadAccess()
}

func invalidInstanceRestoreDownloadAccess() error {
	return errs.New(
		errs.KindStateConflict,
		"Backing Service restore source download does not own this object or attempt",
	)
}
