package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backup"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type BackupWorkSecretResolver interface {
	WorkSecretOperation(context.Context, agentregistration.WorkAuthorization,
		*agentpb.WorkAttemptIdentity) (workexecution.Operation, error)
	ResolveWorkSecretSlots(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.WorkAttemptIdentity,
		uint32,
	) (*agentpb.BackupWorkInput, map[agentpb.BackupSecretSlotPurpose][]byte, error)
	ResolveInstanceRestoreWorkSecretSlots(context.Context, agentregistration.WorkAuthorization,
		*agentpb.WorkAttemptIdentity, uint32) (backup.InstanceRestoreSecretDelivery, error)
	UseMySQLCandidateBootstrap(context.Context, agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLBootstrapRequest, secretvalue.PlaintextConsumer) error
	UseMySQLCandidateServingRoot(context.Context, agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLServingRootRequest, secretvalue.PlaintextConsumer) error
}

func (server *Server) ConfigureBackupWorkSecrets(resolver BackupWorkSecretResolver) error {
	if server == nil || resolver == nil || server.backupWorkSecrets != nil {
		return errs.New(errs.KindInternal, "native Backup credential configuration is invalid")
	}
	server.backupWorkSecrets = resolver
	return nil
}

func (server *Server) respondToBackupWorkSecret(stream agentpb.AgentChannel_ConnectServer, session *Session,
	generation uint64, message *agentpb.AgentMessage,
) (bool, error) {
	if request := message.GetBackupWorkSecretRequest(); request != nil {
		return true, server.deliverBackupWorkSecrets(stream, session, generation, request)
	}
	if request := message.GetBackingChangeMysqlBootstrapRequest(); request != nil {
		return true, server.deliverMySQLBootstrap(stream, session, generation, request)
	}
	if request := message.GetBackingChangeMysqlServingRootRequest(); request != nil {
		return true, server.deliverMySQLServingRoot(stream, session, generation, request)
	}
	return server.respondToPostgresCandidateCredentials(stream, session, generation, message)
}

func (server *Server) deliverBackupWorkSecrets(stream agentpb.AgentChannel_ConnectServer, session *Session,
	generation uint64, request *agentpb.BackupWorkSecretRequest,
) error {
	if request == nil || executionplan.RejectUnknown(request) != nil {
		return errs.New(errs.KindValidationFailed, "Backup credential request is invalid")
	}
	if server.backupWorkSecrets == nil {
		return errs.New(errs.KindInternal, "native Backup credentials are not configured")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return err
	}
	return server.deliverAuthorizedBackupWorkSecrets(session.ctx, stream, authorization, request)
}

func (server *Server) deliverAuthorizedBackupWorkSecrets(ctx context.Context, stream agentpb.AgentChannel_ConnectServer,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackupWorkSecretRequest,
) error {
	operation, err := server.backupWorkSecrets.WorkSecretOperation(ctx, authorization, request.Attempt)
	if err != nil {
		return err
	}
	switch operation {
	case workexecution.BackingChange:
		if server.backingChangeGrants == nil || server.maintenance {
			return errs.New(
				errs.KindStateConflict,
				"Backing Service restore credentials are unavailable on this channel",
			)
		}
		delivery, err := server.backupWorkSecrets.ResolveInstanceRestoreWorkSecretSlots(ctx, authorization,
			request.Attempt, request.SourceOrdinal)
		defer delivery.Clear()
		if err != nil {
			return err
		}
		return sendInstanceRestoreWorkSecrets(ctx, stream, request.Attempt, authorization.Identity(), delivery)
	case workexecution.Backup, workexecution.Restore, workexecution.BackupPrune:
	default:
		return errs.New(errs.KindStateConflict, "Native work operation cannot request Backup credentials")
	}
	assignment, slots, err := server.backupWorkSecrets.ResolveWorkSecretSlots(
		ctx,
		authorization,
		request.Attempt,
		request.SourceOrdinal,
	)
	defer clearBackupSecretSlots(slots)
	if err != nil {
		return err
	}
	return sendBackupWorkSecrets(
		ctx,
		stream,
		assignment,
		request.Attempt,
		request.SourceOrdinal,
		authorization.Identity(),
		slots,
	)
}
